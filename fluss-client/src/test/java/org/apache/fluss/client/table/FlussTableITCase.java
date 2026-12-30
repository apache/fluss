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

package org.apache.fluss.client.table;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.lookup.LookupResult;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.DeleteResult;
import org.apache.fluss.client.table.writer.RetractResult;
import org.apache.fluss.client.table.writer.TableWriter;
import org.apache.fluss.client.table.writer.Upsert;
import org.apache.fluss.client.table.writer.UpsertResult;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.DeletionDisabledException;
import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.TestFileSystem;
import org.apache.fluss.metadata.AggFunctions;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.TestData;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.indexed.IndexedRow;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.tablet.TabletServer;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.BigIntType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.StringType;

import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.client.table.scanner.batch.BatchScanUtils.collectRows;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR_PK;
import static org.apache.fluss.record.TestData.DATA3_SCHEMA_PK;
import static org.apache.fluss.testutils.DataTestUtils.assertRowValueEquals;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.keyRow;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.InternalRowAssert.assertThatRow;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** IT case for {@link FlussTable}. */
class FlussTableITCase extends ClientToServerITCaseBase {

    private static final Schema SEQUENCE_SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("ts", DataTypes.INT().copy(false))
                    .column("v", DataTypes.INT())
                    .primaryKey("id")
                    .sequenceGroup(
                            Schema.SequenceGroup.builder("g").sequenceBy("ts").columns("v").build())
                    .build();

    private final TestTableNames tableNames = new TestTableNames();
    private final TablePath data1TablePath = tableNames.tablePath(TestData.DATA1_TABLE_PATH);
    private final TablePath data1TablePathPk = tableNames.tablePath(TestData.DATA1_TABLE_PATH_PK);

    @Test
    void testGetDescriptor() throws Exception {
        createTable(data1TablePathPk, DATA1_TABLE_DESCRIPTOR_PK, false);
        // get table descriptor.
        Table table = conn.getTable(data1TablePathPk);
        TableInfo tableInfo = table.getTableInfo();

        // the created table info will be applied with additional replica factor property
        TableDescriptor expected =
                DATA1_TABLE_DESCRIPTOR_PK
                        .withReplicationFactor(3)
                        .withDataLakeFormat(DataLakeFormat.PAIMON);
        Map<String, String> options = new HashMap<>(expected.getProperties());
        options.put(ConfigOptions.TABLE_KV_FORMAT_VERSION.key(), "2");
        options.put(
                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                String.valueOf(KvValueLayout.PLAIN.version()));
        expected = expected.withProperties(options);
        assertThat(tableInfo.toTableDescriptor()).isEqualTo(expected);
    }

    @Test
    void testAppendOnly() throws Exception {
        createTable(data1TablePath, DATA1_TABLE_DESCRIPTOR, false);
        try (Table table = conn.getTable(data1TablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            appendWriter.append(row(1, "a")).get();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Disabled("TODO, fix me in #116")
    void testAppendWithSmallBuffer(boolean indexedFormat) throws Exception {
        TableDescriptor desc =
                indexedFormat
                        ? TableDescriptor.builder()
                                .schema(DATA1_SCHEMA)
                                .distributedBy(3)
                                .logFormat(LogFormat.INDEXED)
                                .build()
                        : DATA1_TABLE_DESCRIPTOR;
        createTable(data1TablePath, desc, false);
        Configuration config = new Configuration(clientConf);
        // only 1kb memory size, and 64 bytes page size.
        config.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, new MemorySize(2048));
        config.set(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE, new MemorySize(64));
        config.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, new MemorySize(256));
        int expectedSize = 20;
        try (Connection conn = ConnectionFactory.createConnection(config)) {
            Table table = conn.getTable(data1TablePath);
            AppendWriter appendWriter = table.newAppend().createWriter();
            BinaryString value = BinaryString.fromString(StringUtils.repeat("a", 100));
            // should exceed the buffer size, but append successfully
            for (int i = 0; i < expectedSize; i++) {
                appendWriter.append(row(1, value));
            }
            appendWriter.flush();

            // assert the written data
            LogScanner logScanner = createLogScanner(table);
            subscribeFromBeginning(logScanner, table);
            int count = 0;
            while (count < expectedSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    InternalRow row = scanRecord.getRow();
                    assertThat(row.getInt(0)).isEqualTo(1);
                    assertThat(row.getString(1)).isEqualTo(value);
                    count++;
                }
            }
            logScanner.close();
        }
    }

    @Test
    void testPollOnce() throws Exception {
        TableDescriptor desc = DATA1_TABLE_DESCRIPTOR;
        createTable(data1TablePath, desc, false);
        Configuration config = new Configuration(clientConf);
        int expectedSize = 20;
        try (Connection conn = ConnectionFactory.createConnection(config)) {
            Table table = conn.getTable(data1TablePath);
            AppendWriter appendWriter = table.newAppend().createWriter();
            BinaryString value = BinaryString.fromString(StringUtils.repeat("a", 100));
            // should exceed the buffer size, but append successfully
            for (int i = 0; i < expectedSize; i++) {
                appendWriter.append(row(1, value));
            }
            appendWriter.flush();

            // assert the written data
            LogScanner logScanner = createLogScanner(table);
            subscribeFromBeginning(logScanner, table);
            int count = 0;
            while (count < expectedSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                assertThat(scanRecords.isEmpty()).isFalse();
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    InternalRow row = scanRecord.getRow();
                    assertThat(row.getInt(0)).isEqualTo(1);
                    assertThat(row.getString(1)).isEqualTo(value);
                    count++;
                }
            }
            logScanner.close();
        }
    }

    @Test
    void testUpsertWithSmallBuffer() throws Exception {
        TableDescriptor desc =
                TableDescriptor.builder().schema(DATA1_SCHEMA_PK).distributedBy(1, "a").build();
        createTable(data1TablePath, desc, false);
        Configuration config = new Configuration(clientConf);
        // only 1kb memory size, and 64 bytes page size.
        config.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, new MemorySize(2048));
        config.set(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE, new MemorySize(64));
        config.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, new MemorySize(256));
        int expectedSize = 20;
        try (Connection conn = ConnectionFactory.createConnection(config)) {
            Table table = conn.getTable(data1TablePath);
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            BinaryString value = BinaryString.fromString(StringUtils.repeat("a", 100));
            // should exceed the buffer size, but append successfully
            for (int i = 0; i < expectedSize; i++) {
                upsertWriter.upsert(row(i, value));
            }
            upsertWriter.flush();

            // assert the written data
            LogScanner logScanner = createLogScanner(table);
            subscribeFromBeginning(logScanner, table);
            int count = 0;
            while (count < expectedSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.INSERT);
                    InternalRow row = scanRecord.getRow();
                    assertThat(row.getInt(0)).isEqualTo(count);
                    assertThat(row.getString(1)).isEqualTo(value);
                    count++;
                }
            }
            logScanner.close();
        }
    }

    @Test
    void testPutAndLookup() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_put_and_lookup_table");
        createTable(tablePath, DATA1_TABLE_DESCRIPTOR_PK, false);

        Table table = conn.getTable(tablePath);
        verifyPutAndLookup(table, new Object[] {1, "a"});
        TableInfo tableInfo = table.getTableInfo();

        // test put/lookup data for primary table with pk index is not 0
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.STRING())
                        .withComment("a is first column")
                        .column("b", DataTypes.INT())
                        .withComment("b is second column")
                        .primaryKey("b")
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder().schema(schema).distributedBy(3, "b").build();
        // create the table
        TablePath data1PkTablePath2 =
                tableNames.tablePath(data1TablePathPk.getDatabaseName(), "test_pk_table_2");
        createTable(data1PkTablePath2, tableDescriptor, true);

        // now, check put/lookup data
        Table table2 = conn.getTable(data1PkTablePath2);
        verifyPutAndLookup(table2, new Object[] {"a", 1});

        // Test schema change: add new column which equals to DATA2_ROW_TYPE
        admin.alterTable(
                        tableInfo.getTablePath(),
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "c",
                                        DataTypes.STRING(),
                                        null,
                                        TableChange.ColumnPosition.last())),
                        false)
                .get();
        Table newSchemaTable = conn.getTable(tableInfo.getTablePath());
        // schema change case1: read new data with new schema.
        verifyPutAndLookup(newSchemaTable, new Object[] {2, "b", "bb"});
        // schema change case2: read new data with old schema.
        assertThatRow(lookupRow(table.newLookup().createLookuper(), row(2)))
                .withSchema(tableInfo.getSchema().getRowType())
                .isEqualTo(row(2, "b"));
        // schema change case3: read old data with new schema.
        assertThatRow(lookupRow(newSchemaTable.newLookup().createLookuper(), row(1)))
                .withSchema(newSchemaTable.getTableInfo().getSchema().getRowType())
                .isEqualTo(row(1, "a", null));
    }

    @Test
    void testLookupAfterTableDropped() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_lookup_after_table_dropped");
        createTable(tablePath, DATA1_TABLE_DESCRIPTOR_PK, false);

        Table table = conn.getTable(tablePath);
        verifyPutAndLookup(table, new Object[] {1, "a"});
        Lookuper lookuper = table.newLookup().createLookuper();

        admin.dropTable(tablePath, false).get();

        // The tablet servers delete the replicas asynchronously, so a lookup can still succeed
        // right after the drop.
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(lookuper.lookup(row(1)))
                                .failsWithin(Duration.ofMinutes(1))
                                .withThrowableOfType(ExecutionException.class)
                                .withCauseInstanceOf(TableNotExistException.class));
    }

    @Test
    void testLookupAfterTableRecreated() throws Exception {
        TablePath tablePath =
                tableNames.tablePath("test_db_1", "test_lookup_after_table_recreated");
        createTable(tablePath, DATA1_TABLE_DESCRIPTOR_PK, false);

        Table table = conn.getTable(tablePath);
        verifyPutAndLookup(table, new Object[] {1, "a"});
        Lookuper lookuper = table.newLookup().createLookuper();

        admin.dropTable(tablePath, false).get();
        admin.createTable(tablePath, DATA1_TABLE_DESCRIPTOR_PK, false).get();

        // The tablet servers delete the replicas asynchronously, so a lookup can still succeed
        // right after the drop.
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(lookuper.lookup(row(1)))
                                .failsWithin(Duration.ofMinutes(1))
                                .withThrowableOfType(ExecutionException.class)
                                .withCauseInstanceOf(TableNotExistException.class));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLookupAfterPartitionedTableDropped(boolean recreate) throws Exception {
        TablePath tablePath =
                tableNames.tablePath("test_db_1", "test_lookup_after_partitioned_table_dropped");
        Schema schema =
                Schema.newBuilder()
                        .column("dt", DataTypes.STRING())
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .primaryKey("dt", "a")
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("dt")
                        .distributedBy(2, "a")
                        .build();
        createTable(tablePath, descriptor, false);

        Table table = conn.getTable(tablePath);
        verifyPutAndLookup(table, new Object[] {"2026-01-06", 1, "a"});
        // The lookuper caches the id of the partition.
        Lookuper lookuper = table.newLookup().createLookuper();
        assertThat(lookuper.lookup(row("2026-01-06", 1)).get().getRowList()).hasSize(1);

        admin.dropTable(tablePath, false).get();
        if (recreate) {
            admin.createTable(tablePath, descriptor, false).get();
        }

        // A lookup must not report a missing key for a table that no longer exists.
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(lookuper.lookup(row("2026-01-06", 1)))
                                .failsWithin(Duration.ofMinutes(1))
                                .withThrowableOfType(ExecutionException.class)
                                .withCauseInstanceOf(TableNotExistException.class));
    }

    @Test
    void testWriteAfterTableRecreatedWithFewerBuckets() throws Exception {
        TablePath tablePath =
                tableNames.tablePath(
                        "test_db_1", "test_write_after_table_recreated_with_fewer_buckets");
        createTable(
                tablePath,
                TableDescriptor.builder().schema(DATA1_SCHEMA_PK).distributedBy(4, "a").build(),
                false);
        long oldTableId = admin.getTableInfo(tablePath).get().getTableId();

        // The writer and the connection cache the layout of the table with 4 buckets.
        UpsertWriter writer = conn.getTable(tablePath).newUpsert().createWriter();
        writer.upsert(row(0, "a")).get();

        admin.dropTable(tablePath, false).get();
        admin.createTable(
                        tablePath,
                        TableDescriptor.builder()
                                .schema(DATA1_SCHEMA_PK)
                                .distributedBy(1, "a")
                                .build(),
                        false)
                .get();
        // Writes must not reach the replicas of the dropped table, which the tablet servers
        // delete asynchronously.
        retry(
                Duration.ofMinutes(1),
                () -> {
                    for (TabletServer server : FLUSS_CLUSTER_EXTENSION.getTabletServers()) {
                        for (int bucket = 0; bucket < 4; bucket++) {
                            assertThat(
                                            server.getReplicaManager()
                                                    .getReplica(
                                                            new TableBucket(oldTableId, bucket)))
                                    .isInstanceOf(ReplicaManager.NoneReplica.class);
                        }
                    }
                });
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tablePath);

        // The records are routed with the old table id over 4 buckets, of which only bucket 0
        // exists in the re-created table.
        List<CompletableFuture<UpsertResult>> futures = new ArrayList<>();
        for (int key = 0; key < 20; key++) {
            futures.add(writer.upsert(row(key, "b")));
        }
        assertThat(CompletableFuture.runAsync(writer::flush)).succeedsWithin(Duration.ofMinutes(1));
        for (CompletableFuture<UpsertResult> future : futures) {
            assertThat(future)
                    .failsWithin(Duration.ZERO)
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(TableNotExistException.class)
                    .withMessageContaining("recreate the writer");
        }
    }

    @Test
    void testPutAndPrefixLookup() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_put_and_prefix_lookup_table");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .column("c", DataTypes.BIGINT())
                        .column("d", DataTypes.STRING())
                        .primaryKey("a", "b", "c")
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(schema).distributedBy(3, "a", "b").build();
        createTable(tablePath, descriptor, false);
        Table table = conn.getTable(tablePath);
        TableInfo tableInfo = table.getTableInfo();

        // We use strings with length > 7 (e.g., "aaaaaaaaa") for column 'b' to properly test
        // prefix lookup. Previously, short strings hid a bug: Paimon's encoder stores strings
        // longer than 7 characters in a variable-length area, which breaks prefix lookup since
        // the encoded bucket key bytes are no longer a prefix of the encoded primary key bytes.
        // Since 'b' is part of the bucket key (a, b), using longer strings for 'b' ensures we
        // catch such issues.
        verifyPutAndLookup(table, new Object[] {1, "aaaaaaaaa", 1L, "value1"});
        verifyPutAndLookup(table, new Object[] {1, "aaaaaaaaa", 2L, "value2"});
        verifyPutAndLookup(table, new Object[] {1, "aaaaaaaaa", 3L, "value3"});
        verifyPutAndLookup(table, new Object[] {2, "aaaaaaaaa", 4L, "value4"});
        RowType rowType = schema.getRowType();

        // test prefix lookup.
        Schema prefixKeySchema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .build();
        RowType prefixKeyRowType = prefixKeySchema.getRowType();
        Lookuper prefixLookuper =
                table.newLookup().lookupBy(prefixKeyRowType.getFieldNames()).createLookuper();
        CompletableFuture<LookupResult> result = prefixLookuper.lookup(row(1, "aaaaaaaaa"));
        LookupResult prefixLookupResult = result.get();
        assertThat(prefixLookupResult).isNotNull();
        List<InternalRow> rowList = prefixLookupResult.getRowList();
        assertThat(rowList.size()).isEqualTo(3);
        for (int i = 0; i < rowList.size(); i++) {
            assertRowValueEquals(
                    rowType,
                    rowList.get(i),
                    new Object[] {1, "aaaaaaaaa", i + 1L, "value" + (i + 1)});
        }

        result = prefixLookuper.lookup(row(2, "aaaaaaaaa"));
        prefixLookupResult = result.get();
        assertThat(prefixLookupResult).isNotNull();
        rowList = prefixLookupResult.getRowList();
        assertThat(rowList.size()).isEqualTo(1);
        assertRowValueEquals(rowType, rowList.get(0), new Object[] {2, "aaaaaaaaa", 4L, "value4"});

        result = prefixLookuper.lookup(compactedRow(prefixKeyRowType, new Object[] {3, "a"}));
        prefixLookupResult = result.get();
        assertThat(prefixLookupResult).isNotNull();
        rowList = prefixLookupResult.getRowList();
        assertThat(rowList.size()).isEqualTo(0);

        // Test schema change: add new column.
        Schema newSchema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .column("c", DataTypes.BIGINT())
                        .column("d", DataTypes.STRING())
                        .column("e", DataTypes.STRING())
                        .primaryKey("a", "b", "c")
                        .build();
        admin.alterTable(
                        tableInfo.getTablePath(),
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "e",
                                        DataTypes.STRING(),
                                        null,
                                        TableChange.ColumnPosition.last())),
                        false)
                .get();
        try (Connection connection = ConnectionFactory.createConnection(clientConf);
                Table newSchemaTable = connection.getTable(tableInfo.getTablePath())) {
            // schema change case1: read new data with new schema.
            verifyPutAndLookup(
                    newSchemaTable,
                    new Object[] {1, "aaaaaaaaa", 4L, "value4", "add_column_value"});
            // schema change case2: read new data with old schema.
            result = prefixLookuper.lookup(row(1, "aaaaaaaaa"));
            prefixLookupResult = result.get();
            assertThat(prefixLookupResult).isNotNull();
            rowList = prefixLookupResult.getRowList();
            assertThat(rowList.size()).isEqualTo(4);
            for (int i = 0; i < rowList.size(); i++) {
                assertRowValueEquals(
                        rowType,
                        rowList.get(i),
                        new Object[] {1, "aaaaaaaaa", i + 1L, "value" + (i + 1)});
            }
            admin.getTableSchema(tablePath, 1).get();
            // schema change case3: read old data with new schema.
            Lookuper newPrefixLookuper =
                    newSchemaTable
                            .newLookup()
                            .lookupBy(prefixKeyRowType.getFieldNames())
                            .createLookuper();
            result = newPrefixLookuper.lookup(row(1, "aaaaaaaaa"));
            prefixLookupResult = result.get();
            assertThat(prefixLookupResult).isNotNull();
            rowList = prefixLookupResult.getRowList();
            assertThat(rowList.size()).isEqualTo(4);
            for (int i = 0; i < rowList.size(); i++) {
                assertRowValueEquals(
                        rowType,
                        rowList.get(i),
                        new Object[] {
                            1,
                            "aaaaaaaaa",
                            i + 1L,
                            "value" + (i + 1),
                            i == 3 ? "add_column_value" : null
                        });
            }
        }
    }

    @Test
    void testInvalidPrefixLookup() throws Exception {
        // First, test the bucket keys not a prefix subset of primary keys.
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_invalid_prefix_lookup_1");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.BIGINT())
                        .column("c", DataTypes.STRING())
                        .column("d", DataTypes.STRING())
                        .primaryKey("a", "b", "c")
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(schema).distributedBy(3, "a", "c").build();
        createTable(tablePath, descriptor, false);
        Table table = conn.getTable(tablePath);

        assertThatThrownBy(() -> table.newLookup().lookupBy("a", "c").createLookuper())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        ("Can not perform prefix lookup on table '"
                                + tableNames
                                        .tablePath("test_db_1", "test_invalid_prefix_lookup_1")
                                        .toString()
                                + "', "
                                + "because the bucket keys [a, c] is not a prefix subset of the "
                                + "physical primary keys [a, b, c] (excluded partition fields if present)."));

        // Second, test the lookup column names in PrefixLookup not a subset of primary keys.
        tablePath = tableNames.tablePath("test_db_1", "test_invalid_prefix_lookup_2");
        schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .column("c", DataTypes.BIGINT())
                        .column("d", DataTypes.STRING())
                        .primaryKey("a", "b", "c")
                        .build();

        descriptor = TableDescriptor.builder().schema(schema).distributedBy(3, "a", "b").build();
        createTable(tablePath, descriptor, true);
        Table table2 = conn.getTable(tablePath);

        // not match bucket key
        assertThatThrownBy(() -> table2.newLookup().lookupBy("a", "d").createLookuper())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        ("Can not perform prefix lookup on table '"
                                + tableNames
                                        .tablePath("test_db_1", "test_invalid_prefix_lookup_2")
                                        .toString()
                                + "', "
                                + "because the lookup columns [a, d] must contain all bucket keys [a, b] in order."));

        // wrong bucket key order
        assertThatThrownBy(() -> table2.newLookup().lookupBy("b", "a").createLookuper())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        ("Can not perform prefix lookup on table '"
                                + tableNames
                                        .tablePath("test_db_1", "test_invalid_prefix_lookup_2")
                                        .toString()
                                + "', "
                                + "because the lookup columns [b, a] must contain all bucket keys [a, b] in order."));

        assertThatThrownBy(() -> table2.newLookup().lookupBy("a", "b", "c").createLookuper())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        ("Can not perform prefix lookup on table '"
                                + tableNames
                                        .tablePath("test_db_1", "test_invalid_prefix_lookup_2")
                                        .toString()
                                + "', "
                                + "because the lookup columns [a, b, c] equals the physical primary keys [a, b, c]. Please use primary key lookup (Lookuper without lookupBy) instead."));
    }

    @Test
    void testSingleBucketPutAutoIncrementColumnAndLookup() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("col1", DataTypes.STRING())
                        .withComment("col1 is first column")
                        .column("col2", DataTypes.BIGINT())
                        .withComment("col2 is second column, auto increment column")
                        .column("col3", DataTypes.STRING())
                        .withComment("col3 is third column")
                        .enableAutoIncrement("col2")
                        .primaryKey("col1")
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1, "col1")
                        // set a small cache size to test the auto-increment buffer rollover and
                        // recovery logic in case of server failure and schema change.
                        .property(ConfigOptions.TABLE_AUTO_INCREMENT_CACHE_SIZE, 5L)
                        .build();
        // create the table
        TablePath tablePath =
                tableNames.tablePath(data1TablePathPk.getDatabaseName(), "test_pk_table_auto_inc");
        createTable(tablePath, tableDescriptor, true);
        Table autoIncTable = conn.getTable(tablePath);
        Object[][] records = {
            {"a", null, "batch1"},
            {"b", null, "batch1"},
            {"c", null, "batch1"},
            {"d", null, "batch1"},
            {"e", null, "batch1"},
            {"d", null, "batch2"},
            {"e", null, "batch2"}
        };
        partialUpdateRecords(new String[] {"col1", "col3"}, records, autoIncTable);

        Object[][] expectedRecords = {
            {"a", 1L, "batch1"},
            {"b", 2L, "batch1"},
            {"c", 3L, "batch1"},
            {"d", 4L, "batch2"},
            {"e", 5L, "batch2"}
        };
        verifyRecords(expectedRecords, autoIncTable, schema);

        admin.alterTable(
                        tablePath,
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "col4",
                                        DataTypes.INT(),
                                        null,
                                        TableChange.ColumnPosition.last())),
                        false)
                .get();
        Table newSchemaTable = conn.getTable(tablePath);
        Schema newSchema = newSchemaTable.getTableInfo().getSchema();

        // schema change case1: read new data with new schema.
        Object[][] expectedRecordsWithOldSchema = {
            {"a", 1L, "batch1"},
            {"b", 2L, "batch1"},
            {"c", 3L, "batch1"},
            {"d", 4L, "batch2"},
            {"e", 5L, "batch2"}
        };
        verifyRecords(expectedRecordsWithOldSchema, autoIncTable, schema);

        // trigger snapshot to make sure the auto-inc buffer is snapshotted
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        // schema change case2: update new data with new schema.

        Object[][] recordsWithNewSchema = {
            {"a", null, "batch3", 10},
            {"b", null, "batch3", 11},
            {"f", null, "batch3", 12}
        };
        partialUpdateRecords(
                new String[] {"col1", "col3", "col4"}, recordsWithNewSchema, newSchemaTable);

        // schema change case3: read data with old schema.
        expectedRecordsWithOldSchema[0][2] = "batch3";
        expectedRecordsWithOldSchema[1][2] = "batch3";
        verifyRecords(expectedRecordsWithOldSchema, autoIncTable, schema);

        // schema change case4: read data with new schema.
        Object[][] expectedRecordsWithNewSchema = {
            {"a", 1L, "batch3", 10},
            {"b", 2L, "batch3", 11},
            {"c", 3L, "batch1", null},
            {"d", 4L, "batch2", null},
            {"e", 5L, "batch2", null},
            {"f", 6L, "batch3", 12}
        };
        verifyRecords(expectedRecordsWithNewSchema, newSchemaTable, newSchema);

        // kill and restart all tablet server
        for (int i = 0; i < 3; i++) {
            FLUSS_CLUSTER_EXTENSION.stopTabletServer(i);
            FLUSS_CLUSTER_EXTENSION.startTabletServer(i);
        }

        // reconnect fluss server
        conn = ConnectionFactory.createConnection(clientConf);
        newSchemaTable = conn.getTable(tablePath);
        verifyRecords(expectedRecordsWithNewSchema, newSchemaTable, newSchema);

        Object[][] restartWriteRecords = {{"g", null, "batch4", 13}};
        partialUpdateRecords(
                new String[] {"col1", "col3", "col4"}, restartWriteRecords, newSchemaTable);

        // The auto-increment column should start from a new segment for now, and local cached
        // IDs have been discarded.
        Object[][] expectedRestartWriteRecords = {{"g", 7L, "batch4", 13}};
        verifyRecords(expectedRestartWriteRecords, newSchemaTable, newSchema);

        // trigger snapshot to make sure the auto-inc buffer is snapshotted again
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        Object[][] writeRecordsAgain = {
            {"h", null, "batch5", 14},
            {"i", null, "batch5", 15},
            {"j", null, "batch5", 16}
        };
        partialUpdateRecords(
                new String[] {"col1", "col3", "col4"}, writeRecordsAgain, newSchemaTable);

        // kill and restart all tablet server, the recovered id range will hit 10 cache limit
        for (int i = 0; i < 3; i++) {
            FLUSS_CLUSTER_EXTENSION.stopTabletServer(i);
            FLUSS_CLUSTER_EXTENSION.startTabletServer(i);
        }

        Object[][] finalWriteRecords = {{"k", null, "batch6", 17}};
        partialUpdateRecords(
                new String[] {"col1", "col3", "col4"}, finalWriteRecords, newSchemaTable);
        Object[][] expectedFinalRecords = {
            {"h", 8L, "batch5", 14},
            {"i", 9L, "batch5", 15},
            {"j", 10L, "batch5", 16},
            {"k", 11L, "batch6", 17}
        };
        verifyRecords(expectedFinalRecords, newSchemaTable, newSchema);
    }

    @Test
    void testPutAutoIncrementColumnAndLookup() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("dt", DataTypes.STRING())
                        .column("col1", DataTypes.STRING())
                        .withComment("col1 is first column")
                        .column("col2", DataTypes.BIGINT())
                        .withComment("col2 is second column, auto increment column")
                        .column("col3", DataTypes.STRING())
                        .withComment("col3 is third column")
                        .enableAutoIncrement("col2")
                        .primaryKey("dt", "col1")
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("dt")
                        .distributedBy(2, "col1")
                        .build();
        // create the table
        TablePath tablePath =
                tableNames.tablePath(data1TablePathPk.getDatabaseName(), "test_pk_table_auto_inc");
        createTable(tablePath, tableDescriptor, true);
        Table autoIncTable = conn.getTable(tablePath);
        Object[][] records = {
            {"2026-01-06", "a", null, "batch1"},
            {"2026-01-06", "b", null, "batch1"},
            {"2026-01-06", "c", null, "batch1"},
            {"2026-01-06", "d", null, "batch1"},
            {"2026-01-07", "e", null, "batch1"},
            {"2026-01-06", "a", null, "batch2"},
            {"2026-01-06", "b", null, "batch2"},
        };

        // upsert records with auto inc column col1 null value
        partialUpdateRecords(new String[] {"dt", "col1", "col3"}, records, autoIncTable);
        Object[][] expectedRecords = {
            {"2026-01-06", "a", 1L, "batch2"},
            {"2026-01-06", "b", 100001L, "batch2"},
            {"2026-01-06", "c", 2L, "batch1"},
            {"2026-01-06", "d", 100002L, "batch1"},
            {"2026-01-07", "e", 200001L, "batch1"}
        };
        verifyRecords(expectedRecords, autoIncTable, schema);
    }

    @Test
    void testLookupWithInsertIfNotExists() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_invalid_insert_lookup_table");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.INT())
                        .column("d", new StringType(false))
                        .primaryKey("b", "c")
                        .enableAutoIncrement("a")
                        .build();
        TableDescriptor tableDescriptor = TableDescriptor.builder().schema(schema).build();
        createTable(tablePath, tableDescriptor, false);
        Table invalidTable = conn.getTable(tablePath);

        assertThatThrownBy(
                        () -> invalidTable.newLookup().enableInsertIfNotExists().createLookuper())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        ("Lookup with insertIfNotExists enabled cannot be created for table '"
                                + tableNames
                                        .tablePath("test_db_1", "test_invalid_insert_lookup_table")
                                        .toString()
                                + "', "
                                + "because it contains non-nullable columns that are not primary key columns or auto increment columns: [d]."));

        tablePath = tableNames.tablePath("test_db_1", "test_insert_lookup_table");
        schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.INT())
                        .column("d", new StringType(true))
                        .primaryKey("b", "c")
                        .enableAutoIncrement("a")
                        .build();
        tableDescriptor = TableDescriptor.builder().schema(schema).distributedBy(1, "b").build();
        createTable(tablePath, tableDescriptor, true);
        Table table = conn.getTable(tablePath);

        // verify invalid prefix lookup with insert if not exists enabled.
        assertThatThrownBy(
                        () ->
                                table.newLookup()
                                        .lookupBy("b")
                                        .enableInsertIfNotExists()
                                        .createLookuper())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "insertIfNotExists cannot be enabled for prefix key lookup, as currently we only support insertIfNotExists for primary key lookup");

        // swap the order of lookupBy and enableInsertIfNotExists,
        // and verify the exception is still thrown.
        assertThatThrownBy(
                        () ->
                                table.newLookup()
                                        .enableInsertIfNotExists()
                                        .lookupBy("b")
                                        .createLookuper())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "insertIfNotExists cannot be enabled for prefix key lookup, as currently we only support insertIfNotExists for primary key lookup");

        RowType rowType = schema.getRowType();

        Lookuper lookuper = table.newLookup().createLookuper();
        // make sure the key does not exist
        assertThat(lookupRow(lookuper, row(100, 100))).isNull();

        Lookuper insertLookuper = table.newLookup().enableInsertIfNotExists().createLookuper();
        assertRowValueEquals(
                rowType,
                insertLookuper.lookup(row(100, 100)).get().getSingletonRow(),
                new Object[] {1, 100, 100, null});

        // lookup the same key again
        assertRowValueEquals(
                rowType,
                insertLookuper.lookup(row(100, 100)).get().getSingletonRow(),
                new Object[] {1, 100, 100, null});

        // test another key
        assertRowValueEquals(
                rowType,
                insertLookuper.lookup(row(200, 200)).get().getSingletonRow(),
                new Object[] {2, 200, 200, null});
    }

    private void partialUpdateRecords(String[] targetColumns, Object[][] records, Table table) {
        UpsertWriter upsertWriter = table.newUpsert().partialUpdate(targetColumns).createWriter();
        for (Object[] record : records) {
            upsertWriter.upsert(row(record));
            // flush immediately to ensure auto-increment values are assigned sequentially across
            // multiple buckets.
            upsertWriter.flush();
        }
    }

    private void verifyRecords(Object[][] records, Table table, Schema schema) throws Exception {
        Lookuper lookuper = table.newLookup().createLookuper();
        ProjectedRow keyRow = ProjectedRow.from(schema.getPrimaryKeyIndexes());
        for (Object[] record : records) {
            assertThatRow(lookupRow(lookuper, keyRow.replaceRow(row(record))))
                    .withSchema(schema.getRowType())
                    .isEqualTo(row(record));
        }
    }

    @Test
    void testLookupForNotReadyTable() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_lookup_unready_table_t1");
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(DATA1_SCHEMA_PK).distributedBy(10).build();
        long tableId = createTable(tablePath, descriptor, true);
        IndexedRow rowKey = keyRow(DATA1_SCHEMA_PK, new Object[] {1, "a"});
        // retry until all replica ready. Otherwise, the lookup maybe fail. To avoid test unstable,
        // if you want to test the lookup for not ready table, you can comment the following line.
        waitAllReplicasReady(tableId, 10);
        Table table = conn.getTable(tablePath);
        Lookuper lookuper = table.newLookup().createLookuper();
        assertThat(lookupRow(lookuper, rowKey)).isNull();
    }

    @Test
    void testLimitScanPrimaryTable() throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(DATA1_SCHEMA_PK).distributedBy(1).build();
        long tableId = createTable(data1TablePathPk, descriptor, true);
        int insertSize = 10;
        int limitSize = 5;
        try (Connection conn = ConnectionFactory.createConnection(clientConf)) {
            Table table = conn.getTable(data1TablePathPk);
            UpsertWriter upsertWriter = table.newUpsert().createWriter();

            List<Object[]> expectedRows = new ArrayList<>();
            for (int i = 0; i < insertSize; i++) {
                BinaryString value = BinaryString.fromString(StringUtils.repeat("a", i));
                upsertWriter.upsert(row(i, value));
                if (i < limitSize) {
                    expectedRows.add(new Object[] {i, StringUtils.repeat("a", i)});
                }
            }
            upsertWriter.flush();

            TableBucket tb = new TableBucket(tableId, 0);
            List<InternalRow> actualRows =
                    collectRows(table.newScan().limit(limitSize).createBatchScanner(tb));
            assertThat(actualRows.size()).isEqualTo(limitSize);
            for (int i = 0; i < limitSize; i++) {
                assertRowValueEquals(
                        DATA1_SCHEMA.getRowType(), actualRows.get(i), expectedRows.get(i));
            }

            // test projection scan
            int[] projectedFields = new int[] {1};
            for (int i = 0; i < limitSize; i++) {
                expectedRows.set(i, new Object[] {expectedRows.get(i)[1]});
            }
            actualRows =
                    collectRows(
                            table.newScan()
                                    .limit(limitSize)
                                    .project(projectedFields)
                                    .createBatchScanner(tb));
            assertThat(actualRows.size()).isEqualTo(limitSize);
            for (int i = 0; i < limitSize; i++) {
                assertRowValueEquals(
                        DATA1_SCHEMA.getRowType().project(projectedFields),
                        actualRows.get(i),
                        expectedRows.get(i));
            }
        }
    }

    @Test
    void testLimitScanLogTable() throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(DATA1_SCHEMA).distributedBy(1).build();
        long tableId = createTable(data1TablePath, descriptor, true);

        int insertSize = 10;
        int limitSize = 5;
        try (Connection conn = ConnectionFactory.createConnection(clientConf)) {
            Table table = conn.getTable(data1TablePath);
            AppendWriter appendWriter = table.newAppend().createWriter();

            List<Object[]> expectedRows = new ArrayList<>();
            for (int i = 0; i < insertSize; i++) {
                BinaryString value = BinaryString.fromString(StringUtils.repeat("a", i));
                appendWriter.append(row(i, value));
                // limit log scan read the latest limit number of record.
                if (i >= insertSize - limitSize) {
                    expectedRows.add(new Object[] {i, StringUtils.repeat("a", i)});
                }
            }
            appendWriter.flush();

            TableBucket tb = new TableBucket(tableId, 0);
            List<InternalRow> actualRows =
                    collectRows(table.newScan().limit(limitSize).createBatchScanner(tb));
            assertThat(actualRows.size()).isEqualTo(limitSize);
            for (int i = 0; i < limitSize; i++) {
                assertRowValueEquals(
                        DATA1_SCHEMA.getRowType(), actualRows.get(i), expectedRows.get(i));
            }

            // test projection scan
            int[] projectedFields = new int[] {1};
            for (int i = 0; i < limitSize; i++) {
                expectedRows.set(i, new Object[] {expectedRows.get(i)[1]});
            }
            actualRows =
                    collectRows(
                            table.newScan()
                                    .limit(limitSize)
                                    .project(projectedFields)
                                    .createBatchScanner(tb));
            assertThat(actualRows.size()).isEqualTo(limitSize);
            for (int i = 0; i < limitSize; i++) {
                assertRowValueEquals(
                        DATA1_SCHEMA.getRowType().project(projectedFields),
                        actualRows.get(i),
                        expectedRows.get(i));
            }
        }
    }

    @Test
    void testPartialPutAndDelete() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .column("c", DataTypes.INT())
                        .column("d", DataTypes.BOOLEAN())
                        .primaryKey("a")
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder().schema(schema).distributedBy(3, "a").build();
        createTable(data1TablePathPk, tableDescriptor, true);

        // test put a full row
        Table table = conn.getTable(data1TablePathPk);
        verifyPutAndLookup(table, new Object[] {1, "a", 1, true});

        // partial update columns: a, b
        UpsertWriter upsertWriter =
                table.newUpsert().partialUpdate(new int[] {0, 1}).createWriter();
        upsertWriter.upsert(row(1, "aaa", null, null)).get();
        Lookuper lookuper = table.newLookup().createLookuper();

        // check the row
        GenericRow rowKey = row(1);
        assertThat(lookupRow(lookuper, rowKey))
                .isEqualTo(compactedRow(schema.getRowType(), new Object[] {1, "aaa", 1, true}));

        // partial update columns columns: a,b,c
        upsertWriter = table.newUpsert().partialUpdate("a", "b", "c").createWriter();
        upsertWriter.upsert(row(1, "bbb", 222, null)).get();

        // lookup the row
        assertThat(lookupRow(lookuper, rowKey))
                .isEqualTo(compactedRow(schema.getRowType(), new Object[] {1, "bbb", 222, true}));

        // test partial delete, target column is a,b,c
        upsertWriter.delete(row(1, "bbb", 222, null)).get();
        assertThat(lookupRow(lookuper, rowKey))
                .isEqualTo(compactedRow(schema.getRowType(), new Object[] {1, null, null, true}));

        // partial delete, target column is d
        upsertWriter = table.newUpsert().partialUpdate("a", "d").createWriter();
        upsertWriter.delete(row(1, null, null, true)).get();

        // the row should be deleted, shouldn't get the row again
        assertThat(lookupRow(lookuper, rowKey)).isNull();

        table.close();
    }

    @Test
    void testSequenceGroupPartialUpdate() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ts", DataTypes.BIGINT())
                        .column("tie", DataTypes.INT())
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("other", DataTypes.INT())
                        .primaryKey("id")
                        .sequenceGroup(
                                Schema.SequenceGroup.builder("g")
                                        .sequenceBy("ts", "tie")
                                        .columns("a", "b")
                                        .build())
                        .build();
        createTable(
                data1TablePathPk,
                TableDescriptor.builder().schema(schema).distributedBy(1).build(),
                false);
        try (Table table = conn.getTable(data1TablePathPk)) {
            UpsertWriter grouped =
                    table.newUpsert().partialUpdate("id", "ts", "tie", "a", "b").createWriter();
            grouped.upsert(row(1, 100L, 2, 3, 4, null)).get();
            UpsertWriter other = table.newUpsert().partialUpdate("id", "other").createWriter();
            other.upsert(row(1, null, null, null, null, 5)).get();
            assertThat(lookupRow(table.newLookup().createLookuper(), row(1)))
                    .isEqualTo(
                            compactedRow(schema.getRowType(), new Object[] {1, 100L, 2, 3, 4, 5}));

            Lookuper lookup = table.newLookup().createLookuper();
            RowType type = schema.getRowType();
            grouped.delete(row(1, 100L, 3, null, null, null)).get();
            grouped.upsert(row(1, 100L, 2, 7, 8, null)).get();
            assertThatRow(lookupRow(lookup, row(1)))
                    .withSchema(type)
                    .isEqualTo(row(1, 100L, 3, null, null, 5));
            other.delete(row(1, null, null, null, null, null)).get();
            assertThatRow(lookupRow(lookup, row(1)))
                    .withSchema(type)
                    .isEqualTo(row(1, 100L, 3, null, null, null));
            other.upsert(row(2, null, null, null, null, 5)).get();
            other.delete(row(2, null, null, null, null, null)).get();
            assertThat(lookupRow(lookup, row(2))).isNull();

            for (String[] columns :
                    new String[][] {
                        {"id", "ts", "tie"}, {"id", "ts", "a", "b"}, {"id", "ts", "tie", "a"}
                    }) {
                Upsert partial = table.newUpsert().partialUpdate(columns);
                assertThatThrownBy(partial::createWriter)
                        .as("target columns %s", Arrays.asList(columns))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("sequence group");
            }

            Upsert overwrite = table.newUpsert().mergeMode(MergeMode.OVERWRITE);
            UpsertWriter group =
                    overwrite.partialUpdate("id", "ts", "tie", "a", "b").createWriter();
            group.upsert(row(1, 50L, 1, 7, 8, null)).get();
            grouped.upsert(row(1, 40L, 2, 3, 4, null)).get();
            assertThatRow(lookupRow(lookup, row(1)))
                    .withSchema(type)
                    .isEqualTo(row(1, 50L, 1, 7, 8, null));
            UpsertWriter sequence = overwrite.partialUpdate("id", "ts").createWriter();
            sequence.upsert(row(1, 30L, null, null, null, null)).get();
            assertThatRow(lookupRow(lookup, row(1)))
                    .withSchema(type)
                    .isEqualTo(row(1, 30L, 1, 7, 8, null));
            grouped.upsert(row(1, 40L, 2, 3, 4, null)).get();
            assertThatRow(lookupRow(lookup, row(1)))
                    .withSchema(type)
                    .isEqualTo(row(1, 40L, 2, 3, 4, null));
            UpsertWriter split = overwrite.partialUpdate("id", "a").createWriter();
            split.upsert(row(1, null, null, 9, null, null)).get();
            assertThatRow(lookupRow(lookup, row(1)))
                    .withSchema(type)
                    .isEqualTo(row(1, 40L, 2, 9, 4, null));
            split.delete(row(1, null, null, null, null, null)).get();
            assertThatRow(lookupRow(lookup, row(1)))
                    .withSchema(type)
                    .isEqualTo(row(1, 40L, 2, null, 4, null));
            group.delete(row(1, null, null, null, null, null)).get();
            assertThat(lookupRow(lookup, row(1))).isNull();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"allow", "ignore", "disable"})
    void testSequenceGroupOverwrite(String behavior) throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "overwrite_" + behavior);
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(SEQUENCE_SCHEMA)
                        .distributedBy(1)
                        .properties(
                                Collections.singletonMap(
                                        ConfigOptions.TABLE_DELETE_BEHAVIOR.key(), behavior))
                        .build(),
                false);
        try (Table table = conn.getTable(path)) {
            Lookuper lookup = table.newLookup().createLookuper();
            UpsertWriter normal = table.newUpsert().createWriter();
            UpsertWriter overwrite =
                    table.newUpsert().mergeMode(MergeMode.OVERWRITE).createWriter();
            normal.upsert(row(1, 999, 1)).get();
            overwrite.upsert(row(1, 10, 2)).get();
            assertThatRow(lookupRow(lookup, row(1)))
                    .withSchema(SEQUENCE_SCHEMA.getRowType())
                    .isEqualTo(row(1, 10, 2));
            normal.upsert(row(1, 11, 3)).get();
            normal.upsert(row(1, 9, 4)).get();
            assertThatRow(lookupRow(lookup, row(1)))
                    .withSchema(SEQUENCE_SCHEMA.getRowType())
                    .isEqualTo(row(1, 11, 3));
            if ("disable".equals(behavior)) {
                assertThatThrownBy(() -> overwrite.delete(row(1, null, null)).get())
                        .isInstanceOf(ExecutionException.class)
                        .hasCauseInstanceOf(DeletionDisabledException.class);
            } else {
                overwrite.delete(row(1, null, null)).get();
            }
            if ("allow".equals(behavior)) {
                assertThat(lookupRow(lookup, row(1))).isNull();
            } else {
                assertThatRow(lookupRow(lookup, row(1)))
                        .withSchema(SEQUENCE_SCHEMA.getRowType())
                        .isEqualTo(row(1, 11, 3));
            }
        }
    }

    @Test
    void testOverwriteWithoutMergeEngineOrSequenceGroups() throws Exception {
        createTable(data1TablePathPk, DATA1_TABLE_DESCRIPTOR_PK, false);
        try (Table table = conn.getTable(data1TablePathPk)) {
            assertThatThrownBy(
                            () -> table.newUpsert().mergeMode(MergeMode.OVERWRITE).createWriter())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("has neither configured");
        }
    }

    @Test
    void testSequenceGroupOverwriteWithSkipUnchanged() throws Exception {
        createTable(
                data1TablePathPk,
                TableDescriptor.builder()
                        .schema(SEQUENCE_SCHEMA)
                        .distributedBy(1)
                        .properties(
                                Collections.singletonMap(
                                        ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key(), "true"))
                        .build(),
                false);
        try (Table table = conn.getTable(data1TablePathPk)) {
            assertThatThrownBy(
                            () -> table.newUpsert().mergeMode(MergeMode.OVERWRITE).createWriter())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(
                            "MergeMode.OVERWRITE cannot be used with table.upsert.skip-unchanged enabled.");
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = KvFormat.class,
            names = {"COMPACTED", "INDEXED"})
    void testSparseConditionalDelete(KvFormat format) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("other", DataTypes.INT().copy(false))
                        .column("ts", DataTypes.INT().copy(false))
                        .column("v", DataTypes.INT())
                        .primaryKey("id")
                        .sequenceGroup(
                                Schema.SequenceGroup.builder("g")
                                        .sequenceBy("ts")
                                        .columns("v")
                                        .build())
                        .build();
        createTable(
                data1TablePathPk,
                TableDescriptor.builder().schema(schema).kvFormat(format).distributedBy(1).build(),
                false);
        try (Table table = conn.getTable(data1TablePathPk)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, 7, 10, 42)).get();
            writer.delete(row(1, null, 11, null)).get();
            assertThatRow(lookupRow(table.newLookup().createLookuper(), row(1)))
                    .withSchema(schema.getRowType())
                    .isEqualTo(row(1, 7, 11, null));
            assertThatThrownBy(() -> writer.delete(row(1, null, null, null)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Sequence column 'ts' must not be null.");
        }
    }

    @Test
    void testSequenceGroupWritesAfterAddColumn() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ts", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .column("ts2", DataTypes.INT())
                        .column("v2", DataTypes.INT())
                        .primaryKey("id")
                        .sequenceGroup(
                                Schema.SequenceGroup.builder("first")
                                        .sequenceBy("ts")
                                        .columns("v")
                                        .build())
                        .sequenceGroup(
                                Schema.SequenceGroup.builder("second")
                                        .sequenceBy("ts2")
                                        .columns("v2")
                                        .removeRecordOnDelete(true)
                                        .build())
                        .build();
        createTable(
                data1TablePathPk,
                TableDescriptor.builder().schema(schema).distributedBy(1).build(),
                false);
        try (Table oldTable = conn.getTable(data1TablePathPk)) {
            UpsertWriter full = oldTable.newUpsert().createWriter();
            full.upsert(row(3, 10, 42, 20, 7)).get();
            full.upsert(row(4, 10, 42, 20, 7)).get();
            UpsertWriter partial =
                    oldTable.newUpsert().partialUpdate("id", "ts", "v", "ts2", "v2").createWriter();
            TableChange addColumn =
                    TableChange.addColumn(
                            "extra", DataTypes.INT(), null, TableChange.ColumnPosition.last());
            admin.alterTable(data1TablePathPk, Collections.singletonList(addColumn), false).get();

            try (Table table = conn.getTable(data1TablePathPk)) {
                RowType rowType = table.getTableInfo().getSchema().getRowType();
                Lookuper lookup = table.newLookup().createLookuper();
                UpsertWriter writer = table.newUpsert().createWriter();
                writer.delete(row(3, 11, null, 19, null, null)).get();
                assertThatRow(lookupRow(lookup, row(3)))
                        .withSchema(rowType)
                        .isEqualTo(row(3, 11, null, 20, 7, null));
                writer.delete(row(4, 9, null, 19, null, null)).get();
                assertThat(lookupRow(lookup, row(4))).isNotNull();
                writer.delete(row(4, 9, null, 20, null, null)).get();
                assertThat(lookupRow(lookup, row(4))).isNull();
                writer.upsert(row(4, 8, 43, 18, 7, null)).get();
                assertThat(lookupRow(lookup, row(4))).isNotNull();
                writer.upsert(row(1, 100, 7, null, null, 42)).get();

                // Both writes lose the sequence comparison, but only the full write targets extra.
                partial.upsert(row(1, 90, 8, null, null)).get();
                assertThatRow(lookupRow(lookup, row(1)))
                        .withSchema(rowType)
                        .isEqualTo(row(1, 100, 7, null, null, 42));
                full.upsert(row(1, 90, 8, null, null)).get();
                assertThatRow(lookupRow(lookup, row(1)))
                        .withSchema(rowType)
                        .isEqualTo(row(1, 100, 7, null, null, null));

                partial.upsert(row(2, null, 8, null, null)).get();
                assertThat(lookupRow(lookup, row(2))).isNull();
                full.upsert(row(2, null, 8, null, null)).get();
                assertThatRow(lookupRow(lookup, row(2)))
                        .withSchema(rowType)
                        .isEqualTo(row(2, null, null, null, null, null));
            }
        }
    }

    @Test
    void testInvalidPartialUpdate() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", new StringType(true))
                        .column("c", new BigIntType(false))
                        .primaryKey("a")
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder().schema(schema).distributedBy(3, "a").build();
        createTable(data1TablePathPk, tableDescriptor, true);

        try (Table table = conn.getTable(data1TablePathPk)) {
            // the target columns doesn't contain the primary column, should
            // throw exception
            assertThatThrownBy(() -> table.newUpsert().partialUpdate("b").createWriter())
                    .hasMessage(
                            "The target write columns [b] must contain the primary key columns [a].");

            // the column not in the primary key is nullable, should throw exception
            assertThatThrownBy(() -> table.newUpsert().partialUpdate("a", "b").createWriter())
                    .hasMessage(
                            "Partial Update requires all columns except primary key to be nullable, but column c is NOT NULL.");
            assertThatThrownBy(() -> table.newUpsert().partialUpdate("a", "c").createWriter())
                    .hasMessage(
                            "Partial Update requires all columns except primary key to be nullable, but column c is NOT NULL.");
            assertThatThrownBy(() -> table.newUpsert().partialUpdate("a", "d").createWriter())
                    .hasMessage(
                            ("Can not find target column: d for table "
                                    + tableNames
                                            .tablePath("test_db_1", "test_pk_table_1")
                                            .toString()
                                    + "."));
            assertThatThrownBy(
                            () -> table.newUpsert().partialUpdate(new int[] {0, 3}).createWriter())
                    .hasMessage(
                            ("Invalid target column index: 3 for table "
                                    + tableNames
                                            .tablePath("test_db_1", "test_pk_table_1")
                                            .toString()
                                    + ". The table only has 3 columns."));
        }

        // test invalid auto increment column upsert
        schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.INT())
                        .primaryKey("a")
                        .enableAutoIncrement("c")
                        .build();
        tableDescriptor = TableDescriptor.builder().schema(schema).distributedBy(3, "a").build();
        TablePath tablePath =
                tableNames.tablePath("test_db_1", "test_invalid_auto_increment_column_upsert");
        createTable(tablePath, tableDescriptor, true);
        try (Table table = conn.getTable(tablePath)) {
            assertThatThrownBy(() -> table.newUpsert().createWriter())
                    .hasMessage(
                            "This table has auto increment column [c]. Explicitly specifying values for an auto increment column is not allowed. Please specify non-auto-increment columns as target columns using partialUpdate first.");

            assertThatThrownBy(() -> table.newUpsert().partialUpdate("a", "c").createWriter())
                    .hasMessage(
                            "Explicitly specifying values for the auto increment column c is not allowed.");
        }
    }

    @Test
    void testDelete() throws Exception {
        createTable(data1TablePathPk, DATA1_TABLE_DESCRIPTOR_PK, false);

        // put key.
        InternalRow row = compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        try (Table table = conn.getTable(data1TablePathPk)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            upsertWriter.upsert(row).get();
            Lookuper lookuper = table.newLookup().createLookuper();

            // lookup this key.
            IndexedRow keyRow = keyRow(DATA1_SCHEMA_PK, new Object[] {1, "a"});
            assertThat(lookupRow(lookuper, keyRow)).isEqualTo(row);

            // delete this key.
            upsertWriter.delete(row).get();
            // lookup this key again, will return null.
            assertThat(lookupRow(lookuper, keyRow)).isNull();
        }
    }

    @Test
    void testAppendWhileTableMaybeNotReady() throws Exception {
        // Create table request will complete if the table info was registered in zk, but the table
        // maybe not ready immediately. So, the metadata request possibly get incomplete table info,
        // like the unknown leader. In this case, the append request need retry until the table is
        // ready.
        int bucketNumber = 10;
        TableDescriptor tableDescriptor =
                TableDescriptor.builder().schema(DATA1_SCHEMA).distributedBy(bucketNumber).build();
        createTable(data1TablePath, tableDescriptor, false);

        // append data.
        GenericRow row = row(1, "a");
        try (Table table = conn.getTable(data1TablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            appendWriter.append(row).get();

            // fetch data.
            LogScanner logScanner = createLogScanner(table);
            subscribeFromBeginning(logScanner, table);
            InternalRow result = null;
            while (result == null) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    result = scanRecord.getRow();
                }
            }
            assertThatRow(result).withSchema(DATA1_ROW_TYPE).isEqualTo(row);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"INDEXED", "ARROW", "COMPACTED"})
    void testAppendAndPoll(String format) throws Exception {
        verifyAppendOrPut(true, format, null);
    }

    @ParameterizedTest
    @ValueSource(strings = {"INDEXED", "COMPACTED"})
    void testPutAndPoll(String kvFormat) throws Exception {
        verifyAppendOrPut(false, "ARROW", kvFormat);
    }

    @Test
    void testPutAndPollCompacted() throws Exception {
        verifyAppendOrPut(false, "COMPACTED", "COMPACTED");
    }

    void verifyAppendOrPut(boolean append, String logFormat, @Nullable String kvFormat)
            throws Exception {
        Schema schema =
                append
                        ? Schema.newBuilder()
                                .column("a", DataTypes.INT())
                                .column("b", DataTypes.INT())
                                .column("c", DataTypes.STRING())
                                .column("d", DataTypes.BIGINT())
                                .build()
                        : Schema.newBuilder()
                                .column("a", DataTypes.INT())
                                .column("b", DataTypes.INT())
                                .column("c", DataTypes.STRING())
                                .column("d", DataTypes.BIGINT())
                                .primaryKey("a")
                                .build();
        TableDescriptor.Builder builder =
                TableDescriptor.builder().schema(schema).logFormat(LogFormat.fromString(logFormat));
        if (kvFormat != null) {
            builder.kvFormat(KvFormat.fromString(kvFormat));
        }
        TableDescriptor tableDescriptor = builder.build();
        createTable(data1TablePath, tableDescriptor, false);

        int expectedSize = 30;
        try (Table table = conn.getTable(data1TablePath)) {
            TableWriter tableWriter;
            if (append) {
                tableWriter = table.newAppend().createWriter();
            } else {
                tableWriter = table.newUpsert().createWriter();
            }
            for (int i = 0; i < expectedSize; i++) {
                String value = i % 2 == 0 ? "hello, friend" + i : null;
                GenericRow row = row(i, 100, value, i * 10L);
                if (tableWriter instanceof AppendWriter) {
                    ((AppendWriter) tableWriter).append(row);
                } else {
                    ((UpsertWriter) tableWriter).upsert(row);
                }
                if (i % 10 == 0) {
                    // insert 3 bathes, each batch has 10 rows
                    tableWriter.flush();
                }
            }
        }

        // fetch data.
        try (Table table = conn.getTable(data1TablePath);
                LogScanner logScanner = createLogScanner(table)) {
            subscribeFromBeginning(logScanner, table);
            int count = 0;
            while (count < expectedSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    if (append) {
                        assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    } else {
                        assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.INSERT);
                    }
                    assertThat(scanRecord.getRow().getFieldCount()).isEqualTo(4);
                    assertThat(scanRecord.getRow().getInt(0)).isEqualTo(count);
                    assertThat(scanRecord.getRow().getInt(1)).isEqualTo(100);
                    if (count % 2 == 0) {
                        assertThat(scanRecord.getRow().getString(2).toString())
                                .isEqualTo("hello, friend" + count);
                    } else {
                        // check null values
                        assertThat(scanRecord.getRow().isNullAt(2)).isTrue();
                    }
                    assertThat(scanRecord.getRow().getLong(3)).isEqualTo(count * 10L);
                    count++;
                }
            }
            assertThat(count).isEqualTo(expectedSize);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"INDEXED", "ARROW"})
    void testAppendAndProject(String format) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.STRING())
                        .column("d", DataTypes.BIGINT())
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .logFormat(LogFormat.fromString(format))
                        .build();
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_append_and_project");
        createTable(tablePath, tableDescriptor, false);

        try (Table table = conn.getTable(tablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            int expectedSize = 30;
            for (int i = 0; i < expectedSize; i++) {
                String value = i % 2 == 0 ? "hello, friend" + i : null;
                GenericRow row = row(i, 100, value, i * 10L);
                appendWriter.append(row);
                if (i % 10 == 0) {
                    // insert 3 bathes, each batch has 10 rows
                    appendWriter.flush();
                }
            }

            // fetch data.
            LogScanner logScanner = createLogScanner(table, new int[] {0, 2});
            subscribeFromBeginning(logScanner, table);
            int count = 0;
            while (count < expectedSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    assertThat(scanRecord.getRow().getFieldCount()).isEqualTo(2);
                    assertThat(scanRecord.getRow().getInt(0)).isEqualTo(count);
                    if (count % 2 == 0) {
                        assertThat(scanRecord.getRow().getString(1).toString())
                                .isEqualTo("hello, friend" + count);
                    } else {
                        // check null values
                        assertThat(scanRecord.getRow().isNullAt(1)).isTrue();
                    }
                    count++;
                }
            }
            assertThat(count).isEqualTo(expectedSize);
            logScanner.close();

            // fetch data with projection reorder.
            logScanner = createLogScanner(table, new int[] {2, 0});
            subscribeFromBeginning(logScanner, table);
            count = 0;
            while (count < expectedSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    assertThat(scanRecord.getRow().getFieldCount()).isEqualTo(2);
                    assertThat(scanRecord.getRow().getInt(1)).isEqualTo(count);
                    if (count % 2 == 0) {
                        assertThat(scanRecord.getRow().getString(0).toString())
                                .isEqualTo("hello, friend" + count);
                    } else {
                        // check null values
                        assertThat(scanRecord.getRow().isNullAt(0)).isTrue();
                    }
                    count++;
                }
            }
            assertThat(count).isEqualTo(expectedSize);
            logScanner.close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ARROW", "COMPACTED"})
    void testPutAndProject(String changelogFormat) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.STRING())
                        .column("d", DataTypes.BIGINT())
                        .primaryKey("a")
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .property(ConfigOptions.TABLE_LOG_FORMAT.key(), changelogFormat)
                        .build();
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_pk_table_1");
        createTable(tablePath, tableDescriptor, false);

        int batches = 3;
        int keyId = 0;
        int expectedSize = 0;
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            for (int b = 0; b < batches; b++) {
                // insert 10 rows
                for (int i = keyId; i < keyId + 10; i++) {
                    InternalRow row = row(i, 100, "hello, friend" + i, i * 10L);
                    upsertWriter.upsert(row);
                    expectedSize += 1;
                }
                // update 5 rows: [keyId, keyId+4]
                for (int i = keyId; i < keyId + 5; i++) {
                    InternalRow row = row(i, 200, "HELLO, FRIEND" + i, i * 10L);
                    upsertWriter.upsert(row);
                    expectedSize += 2;
                }
                // delete 1 row: [keyId+5]
                int deleteKey = keyId + 5;
                InternalRow row = row(deleteKey, 100, "hello, friend" + deleteKey, deleteKey * 10L);
                upsertWriter.delete(row);
                expectedSize += 1;
                // flush the mutation batch
                upsertWriter.flush();
                keyId += 10;
            }
        }

        // fetch data.
        try (Table table = conn.getTable(tablePath);
                LogScanner logScanner = createLogScanner(table, new int[] {0, 2, 1})) {
            subscribeFromBeginning(logScanner, table);
            int count = 0;
            int id = 0;
            while (count < expectedSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                Iterator<ScanRecord> iterator = scanRecords.iterator();
                while (iterator.hasNext()) {
                    // 10 inserts
                    for (int i = 0; i < 10; i++) {
                        ScanRecord scanRecord = iterator.next();
                        assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.INSERT);
                        assertThat(scanRecord.getRow().getFieldCount()).isEqualTo(3);
                        assertThat(scanRecord.getRow().getInt(0)).isEqualTo(id);
                        assertThat(scanRecord.getRow().getString(1).toString())
                                .isEqualTo("hello, friend" + id);
                        assertThat(scanRecord.getRow().getInt(2)).isEqualTo(100);
                        count++;
                        id++;
                    }
                    id -= 10;
                    // 10 updates
                    for (int i = 0; i < 5; i++) {
                        ScanRecord beforeRecord = iterator.next();
                        assertThat(beforeRecord.getChangeType())
                                .isEqualTo(ChangeType.UPDATE_BEFORE);
                        assertThat(beforeRecord.getRow().getFieldCount()).isEqualTo(3);
                        assertThat(beforeRecord.getRow().getInt(0)).isEqualTo(id);
                        assertThat(beforeRecord.getRow().getString(1).toString())
                                .isEqualTo("hello, friend" + id);
                        assertThat(beforeRecord.getRow().getInt(2)).isEqualTo(100);

                        ScanRecord afterRecord = iterator.next();
                        assertThat(afterRecord.getChangeType()).isEqualTo(ChangeType.UPDATE_AFTER);
                        assertThat(afterRecord.getRow().getFieldCount()).isEqualTo(3);
                        assertThat(afterRecord.getRow().getInt(0)).isEqualTo(id);
                        assertThat(afterRecord.getRow().getString(1).toString())
                                .isEqualTo("HELLO, FRIEND" + id);
                        assertThat(afterRecord.getRow().getInt(2)).isEqualTo(200);

                        id++;
                        count += 2;
                    }

                    // 1 delete
                    ScanRecord beforeRecord = iterator.next();
                    assertThat(beforeRecord.getChangeType()).isEqualTo(ChangeType.DELETE);
                    assertThat(beforeRecord.getRow().getFieldCount()).isEqualTo(3);
                    assertThat(beforeRecord.getRow().getInt(0)).isEqualTo(id);
                    assertThat(beforeRecord.getRow().getString(1).toString())
                            .isEqualTo("hello, friend" + id);
                    assertThat(beforeRecord.getRow().getInt(2)).isEqualTo(100);
                    count++;
                    id += 5;
                }
            }
            assertThat(count).isEqualTo(expectedSize);
        }
    }

    @Test
    void testPutAndProjectDuringAddColumn() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.STRING())
                        .primaryKey("a")
                        .build();
        TableDescriptor tableDescriptor = TableDescriptor.builder().schema(schema).build();
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_pk_table_1");
        createTable(tablePath, tableDescriptor, false);

        int batches = 3;
        int keyId = 0;
        int expectedSize = 0;

        try (Table table = conn.getTable(tablePath)) {
            // produce data with new schema.
            // Test schema change: add new column which equals to DATA2_ROW_TYPE
            admin.alterTable(
                            tablePath,
                            Collections.singletonList(
                                    TableChange.addColumn(
                                            "d",
                                            DataTypes.BIGINT(),
                                            "add new column",
                                            TableChange.ColumnPosition.last())),
                            false)
                    .get();
            try (Connection connection = ConnectionFactory.createConnection(clientConf);
                    Table newSchemaTable = connection.getTable(tablePath)) {
                UpsertWriter oldSchemaUpsertWriter = table.newUpsert().createWriter();
                UpsertWriter newSchemaUpsertWriter = newSchemaTable.newUpsert().createWriter();
                for (int b = 0; b < batches; b++) {
                    // insert 10 rows with old schema.
                    for (int i = keyId; i < keyId + 10; i++) {
                        InternalRow row = row(i, 100, "hello, friend" + i);
                        oldSchemaUpsertWriter.upsert(row);
                        expectedSize += 1;
                        oldSchemaUpsertWriter.flush();
                    }
                    // update 5 rows with new schema: [keyId, keyId+4]
                    for (int i = keyId; i < keyId + 5; i++) {
                        InternalRow row = row(i, 100, "HELLO, FRIEND" + i, i * 10L);
                        newSchemaUpsertWriter.upsert(row);
                        expectedSize += 2;
                        newSchemaUpsertWriter.flush();
                    }
                    // delete 1 row with old schema: [keyId+5]
                    int deleteKey = keyId + 5;
                    InternalRow row = row(deleteKey, 100, "hello, friend" + deleteKey);
                    oldSchemaUpsertWriter.delete(row);
                    expectedSize += 1;
                    // flush the mutation batch
                    oldSchemaUpsertWriter.flush();
                    keyId += 10;
                }

                // read with new schema
                try (LogScanner logScanner = createLogScanner(newSchemaTable, new int[] {2, 0})) {
                    subscribeFromBeginning(logScanner, table);
                    int count = 0;
                    int id = 0;
                    while (count < expectedSize) {
                        ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                        Iterator<ScanRecord> iterator = scanRecords.iterator();
                        while (iterator.hasNext()) {
                            // 10 inserts
                            for (int i = 0; i < 10; i++) {
                                ScanRecord scanRecord = iterator.next();
                                assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.INSERT);
                                assertThat(scanRecord.getRow().getFieldCount()).isEqualTo(2);
                                assertThat(scanRecord.getRow().getInt(1)).isEqualTo(id);
                                assertThat(scanRecord.getRow().getString(0).toString())
                                        .isEqualTo("hello, friend" + id);
                                count++;
                                id++;
                            }
                            id -= 10;
                            // 10 updates
                            for (int i = 0; i < 5; i++) {
                                ScanRecord beforeRecord = iterator.next();
                                assertThat(beforeRecord.getChangeType())
                                        .isEqualTo(ChangeType.UPDATE_BEFORE);
                                assertThat(beforeRecord.getRow().getFieldCount()).isEqualTo(2);
                                assertThat(beforeRecord.getRow().getInt(1)).isEqualTo(id);
                                assertThat(beforeRecord.getRow().getString(0).toString())
                                        .isEqualTo("hello, friend" + id);

                                ScanRecord afterRecord = iterator.next();
                                assertThat(afterRecord.getChangeType())
                                        .isEqualTo(ChangeType.UPDATE_AFTER);
                                assertThat(afterRecord.getRow().getFieldCount()).isEqualTo(2);
                                assertThat(afterRecord.getRow().getInt(1)).isEqualTo(id);
                                assertThat(afterRecord.getRow().getString(0).toString())
                                        .isEqualTo("HELLO, FRIEND" + id);

                                id++;
                                count += 2;
                            }

                            // 1 delete
                            ScanRecord beforeRecord = iterator.next();
                            assertThat(beforeRecord.getChangeType()).isEqualTo(ChangeType.DELETE);
                            assertThat(beforeRecord.getRow().getFieldCount()).isEqualTo(2);
                            assertThat(beforeRecord.getRow().getInt(1)).isEqualTo(id);
                            assertThat(beforeRecord.getRow().getString(0).toString())
                                    .isEqualTo("hello, friend" + id);
                            count++;
                            id += 5;
                        }
                    }
                    assertThat(count).isEqualTo(expectedSize);
                }
            }
        }
    }

    @Test
    void testInvalidColumnProjection() throws Exception {
        TableDescriptor tableDescriptor =
                TableDescriptor.builder().schema(DATA1_SCHEMA).logFormat(LogFormat.INDEXED).build();
        createTable(data1TablePath, tableDescriptor, false);
        Table table = conn.getTable(data1TablePath);

        // validation on projection
        assertThatThrownBy(() -> createLogScanner(table, new int[] {1, 2, 3, 4, 5}))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Projected field index 2 is out of bound for schema ROW<`a` INT, `b` STRING>");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testFirstRowMergeEngine(boolean doProjection) throws Exception {
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA_PK)
                        .property(ConfigOptions.TABLE_MERGE_ENGINE, MergeEngineType.FIRST_ROW)
                        .build();
        RowType rowType = DATA1_SCHEMA_PK.getRowType();
        String tableName =
                String.format(
                        "test_first_row_merge_engine_with_%s",
                        doProjection ? "projection" : "no_projection");
        TablePath tablePath = TablePath.of("test_db_1", tableName);
        createTable(tablePath, tableDescriptor, false);

        int rows = 5;
        int duplicateNum = 10;
        int batchSize = 3;
        int count = 0;
        try (Table table = conn.getTable(tablePath)) {
            // first, put rows
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            List<InternalRow> expectedScanRows = new ArrayList<>(rows);
            List<InternalRow> expectedLookupRows = new ArrayList<>(rows);
            for (int id = 0; id < rows; id++) {
                for (int num = 0; num < duplicateNum; num++) {
                    upsertWriter.upsert(row(id, "value_" + num));
                    if (count++ > batchSize) {
                        upsertWriter.flush();
                        count = 0;
                    }
                }

                expectedLookupRows.add(row(id, "value_0"));
                expectedScanRows.add(doProjection ? row(id) : row(id, "value_0"));
            }

            upsertWriter.flush();

            Lookuper lookuper = table.newLookup().createLookuper();
            // now, get rows by lookup
            for (int id = 0; id < rows; id++) {
                InternalRow gotRow = lookuper.lookup(row(id)).get().getSingletonRow();
                assertThatRow(gotRow).withSchema(rowType).isEqualTo(expectedLookupRows.get(id));
            }

            Scan scan = table.newScan();
            if (doProjection) {
                scan = scan.project(new int[] {0}); // do projection.
            }
            LogScanner logScanner = scan.createLogScanner();

            logScanner.subscribeFromBeginning(0);
            List<ScanRecord> actualLogRecords = new ArrayList<>(0);
            while (actualLogRecords.size() < rows) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                scanRecords.forEach(actualLogRecords::add);
            }
            logScanner.close();
            assertThat(actualLogRecords).hasSize(rows);
            for (int i = 0; i < actualLogRecords.size(); i++) {
                ScanRecord scanRecord = actualLogRecords.get(i);
                assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.INSERT);
                assertThatRow(scanRecord.getRow())
                        .withSchema(doProjection ? rowType.project(new int[] {0}) : rowType)
                        .isEqualTo(expectedScanRows.get(i));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSkipUnchangedUpsertsIsOptIn(boolean skipUnchanged) throws Exception {
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA_PK)
                        .property(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED, skipUnchanged)
                        .build();
        RowType rowType = DATA1_SCHEMA_PK.getRowType();
        TablePath tablePath =
                tableNames.tablePath("test_db_1", "test_skip_unchanged_upserts_" + skipUnchanged);
        createTable(tablePath, tableDescriptor, false);

        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            // insert a row
            upsertWriter.upsert(row(0, "v0"));
            // value-identical upserts: should be no-ops that emit no changelog
            upsertWriter.upsert(row(0, "v0"));
            upsertWriter.upsert(row(0, "v0"));
            // a field differs: should emit an update changelog
            upsertWriter.upsert(row(0, "v1"));
            // delete the row: should emit a delete changelog
            upsertWriter.delete(row(0, "v1"));
            upsertWriter.flush();

            // Identical writes emit changelog only when suppression is disabled.
            List<ScanRecord> expected = new ArrayList<>();
            expected.add(new ScanRecord(-1, -1, ChangeType.INSERT, row(0, "v0")));
            if (!skipUnchanged) {
                for (int i = 0; i < 2; i++) {
                    expected.add(new ScanRecord(-1, -1, ChangeType.UPDATE_BEFORE, row(0, "v0")));
                    expected.add(new ScanRecord(-1, -1, ChangeType.UPDATE_AFTER, row(0, "v0")));
                }
            }
            expected.add(new ScanRecord(-1, -1, ChangeType.UPDATE_BEFORE, row(0, "v0")));
            expected.add(new ScanRecord(-1, -1, ChangeType.UPDATE_AFTER, row(0, "v1")));
            expected.add(new ScanRecord(-1, -1, ChangeType.DELETE, row(0, "v1")));

            LogScanner logScanner = table.newScan().createLogScanner();
            logScanner.subscribeFromBeginning(0);
            List<ScanRecord> actualLogRecords = new ArrayList<>(expected.size());
            while (actualLogRecords.size() < expected.size()) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                scanRecords.forEach(actualLogRecords::add);
            }
            assertThat(logScanner.poll(Duration.ofSeconds(1))).isEmpty();
            logScanner.close();

            assertThat(actualLogRecords).hasSize(expected.size());
            for (int i = 0; i < actualLogRecords.size(); i++) {
                ScanRecord actual = actualLogRecords.get(i);
                assertThat(actual.getChangeType()).isEqualTo(expected.get(i).getChangeType());
                assertThatRow(actual.getRow())
                        .withSchema(rowType)
                        .isEqualTo(expected.get(i).getRow());
            }
        }
    }

    @Test
    void testSkipUnchangedPartialUpdatesAndDeletes() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .column("data", DataTypes.STRING())
                        .primaryKey("id")
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1, "id")
                        .property(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED, true)
                        .build();
        RowType rowType = schema.getRowType();
        TablePath tablePath =
                tableNames.tablePath("test_db_1", "test_skip_unchanged_partial_update");
        createTable(tablePath, tableDescriptor, false);

        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter fullWriter = table.newUpsert().createWriter();
            fullWriter.upsert(row(0, "v0", "kept")).get();

            UpsertWriter keyOnlyWriter = table.newUpsert().partialUpdate("id").createWriter();
            // A primary-key-only partial upsert leaves the complete row unchanged.
            keyOnlyWriter.upsert(row(0, null, null)).get();

            UpsertWriter partialWriter =
                    table.newUpsert().partialUpdate("id", "name").createWriter();
            // unchanged partial upsert: no changelog
            partialWriter.upsert(row(0, "v0", null)).get();
            // changed partial upsert: normal update changelog
            partialWriter.upsert(row(0, "v1", null)).get();
            // unchanged partial upsert: no changelog
            partialWriter.upsert(row(0, "v1", null)).get();
            // changed partial delete: clears name and emits an update changelog
            partialWriter.delete(row(0, "v1", null)).get();
            // unchanged partial delete: no changelog
            partialWriter.delete(row(0, null, null)).get();
            partialWriter.flush();

            List<ScanRecord> expected = new ArrayList<>();
            expected.add(new ScanRecord(-1, -1, ChangeType.INSERT, row(0, "v0", "kept")));
            expected.add(new ScanRecord(-1, -1, ChangeType.UPDATE_BEFORE, row(0, "v0", "kept")));
            expected.add(new ScanRecord(-1, -1, ChangeType.UPDATE_AFTER, row(0, "v1", "kept")));
            expected.add(new ScanRecord(-1, -1, ChangeType.UPDATE_BEFORE, row(0, "v1", "kept")));
            expected.add(new ScanRecord(-1, -1, ChangeType.UPDATE_AFTER, row(0, null, "kept")));

            LogScanner logScanner = table.newScan().createLogScanner();
            logScanner.subscribeFromBeginning(0);
            List<ScanRecord> actualLogRecords = new ArrayList<>(expected.size());
            while (actualLogRecords.size() < expected.size()) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                scanRecords.forEach(actualLogRecords::add);
            }
            assertThat(logScanner.poll(Duration.ofSeconds(1))).isEmpty();
            logScanner.close();

            assertThat(actualLogRecords).hasSize(expected.size());
            for (int i = 0; i < actualLogRecords.size(); i++) {
                ScanRecord actual = actualLogRecords.get(i);
                assertThat(actual.getChangeType()).isEqualTo(expected.get(i).getChangeType());
                assertThatRow(actual.getRow())
                        .withSchema(rowType)
                        .isEqualTo(expected.get(i).getRow());
            }

            Lookuper lookuper = table.newLookup().createLookuper();
            assertThatRow(lookuper.lookup(row(0)).get().getSingletonRow())
                    .withSchema(rowType)
                    .isEqualTo(row(0, null, "kept"));
        }
    }

    @ParameterizedTest
    @CsvSource({"none,3", "lz4_frame,3", "zstd,3", "zstd,9"})
    void testArrowCompressionAndProject(String compression, String level) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.STRING())
                        .column("d", DataTypes.BIGINT())
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .property(ConfigOptions.TABLE_LOG_ARROW_COMPRESSION_TYPE.key(), compression)
                        .property(ConfigOptions.TABLE_LOG_ARROW_COMPRESSION_ZSTD_LEVEL.key(), level)
                        .build();
        TablePath tablePath =
                tableNames.tablePath("test_db_1", "test_arrow_" + compression + level);
        createTable(tablePath, tableDescriptor, false);

        try (Connection conn = ConnectionFactory.createConnection(clientConf);
                Table table = conn.getTable(tablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            int expectedSize = 30;
            for (int i = 0; i < expectedSize; i++) {
                String value = i % 2 == 0 ? "hello, friend " + i : null;
                InternalRow row = row(i, 100, value, i * 10L);
                appendWriter.append(row);
                if (i % 10 == 0) {
                    // insert 3 bathes, each batch has 10 rows
                    appendWriter.flush();
                }
            }

            // fetch data without project.
            LogScanner logScanner = createLogScanner(table);
            subscribeFromBeginning(logScanner, table);
            int count = 0;
            while (count < expectedSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {

                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    assertThat(scanRecord.getRow().getInt(0)).isEqualTo(count);
                    assertThat(scanRecord.getRow().getInt(1)).isEqualTo(100);
                    if (count % 2 == 0) {
                        assertThat(scanRecord.getRow().getString(2).toString())
                                .isEqualTo("hello, friend " + count);
                    } else {
                        // check null values
                        assertThat(scanRecord.getRow().isNullAt(2)).isTrue();
                    }
                    count++;
                }
            }
            assertThat(count).isEqualTo(expectedSize);
            logScanner.close();

            // fetch data with project.
            logScanner = createLogScanner(table, new int[] {0, 2});
            subscribeFromBeginning(logScanner, table);
            count = 0;
            while (count < expectedSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    assertThat(scanRecord.getRow().getFieldCount()).isEqualTo(2);
                    assertThat(scanRecord.getRow().getInt(0)).isEqualTo(count);
                    if (count % 2 == 0) {
                        assertThat(scanRecord.getRow().getString(1).toString())
                                .isEqualTo("hello, friend " + count);
                    } else {
                        // check null values
                        assertThat(scanRecord.getRow().isNullAt(1)).isTrue();
                    }
                    count++;
                }
            }
            assertThat(count).isEqualTo(expectedSize);
            logScanner.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testMergeEngineWithVersion(boolean doProjection) throws Exception {
        // Create table.
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(DATA3_SCHEMA_PK)
                        .property(ConfigOptions.TABLE_MERGE_ENGINE, MergeEngineType.VERSIONED)
                        .property(ConfigOptions.TABLE_MERGE_ENGINE_VERSION_COLUMN, "b")
                        .build();
        RowType rowType = DATA3_SCHEMA_PK.getRowType();
        String tableName =
                String.format(
                        "test_merge_engine_with_version_with_%s",
                        doProjection ? "projection" : "no_projection");
        TablePath tablePath = TablePath.of("test_db_1", tableName);
        createTable(tablePath, tableDescriptor, false);

        int rows = 3;
        try (Table table = conn.getTable(tablePath)) {
            // put rows.
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            List<ScanRecord> expectedScanRecords = new ArrayList<>(rows);
            // init rows.
            for (int id = 0; id < rows; id++) {
                upsertWriter.upsert(row(id, 1000L));

                expectedScanRecords.add(
                        doProjection ? new ScanRecord(row(id)) : new ScanRecord(row(id, 1000L)));
            }
            upsertWriter.flush();

            // update row if id=0 and version < 1000L, will not update
            int oldVersionRecordCount = 20;
            int batchSize = 3;
            int count = 0;
            for (int i = 0; i < oldVersionRecordCount; i++) {
                upsertWriter.upsert(row(0, 999L));
                if (count++ > batchSize) {
                    upsertWriter.flush();
                    count = 0;
                }
            }

            // update if version> 1000L
            upsertWriter.upsert(row(1, 1001L));
            // update_before record, don't care about offset/timestamp
            expectedScanRecords.add(
                    new ScanRecord(
                            -1,
                            -1,
                            ChangeType.UPDATE_BEFORE,
                            doProjection ? row(1) : row(1, 1000L)));
            // update_after record
            expectedScanRecords.add(
                    new ScanRecord(
                            -1,
                            -1,
                            ChangeType.UPDATE_AFTER,
                            doProjection ? row(1) : row(1, 1001L)));
            rows = rows + 2;

            upsertWriter.flush();

            Scan scan = table.newScan();
            if (doProjection) {
                scan = scan.project(new int[] {0}); // do projection.
            }
            LogScanner logScanner = scan.createLogScanner();
            logScanner.subscribeFromBeginning(0);
            List<ScanRecord> actualLogRecords = new ArrayList<>(rows);
            while (actualLogRecords.size() < rows) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                scanRecords.forEach(actualLogRecords::add);
            }
            logScanner.close();

            assertThat(actualLogRecords).hasSize(rows);
            for (int i = 0; i < rows; i++) {
                ScanRecord actualScanRecord = actualLogRecords.get(i);
                ScanRecord expectedRecord = expectedScanRecords.get(i);
                assertThat(actualScanRecord.getChangeType())
                        .isEqualTo(expectedRecord.getChangeType());
                assertThatRow(actualScanRecord.getRow())
                        .withSchema(doProjection ? rowType.project(new int[] {0}) : rowType)
                        .isEqualTo(expectedRecord.getRow());
            }
        }
    }

    @Test
    void testFileSystemRecognizeConnectionConf() throws Exception {
        Configuration config = new Configuration(clientConf);
        config.setString("client.fs.test.key", "fs_test_value");
        config.setString("client.test.key", "client_test_value");
        try (Connection ignore = ConnectionFactory.createConnection(config)) {
            FsPath fsPath = new FsPath("test:///f1");
            TestFileSystem testFileSystem = (TestFileSystem) fsPath.getFileSystem();
            Configuration filesystemConf = testFileSystem.getConfiguration();
            assertThat(filesystemConf.toMap())
                    .containsExactlyEntriesOf(
                            Collections.singletonMap("test.key", "fs_test_value"));
        }
    }

    // ---------------------- PK with COMPACTED log tests ----------------------
    @Test
    void testPkUpsertAndPollWithCompactedLog() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.STRING())
                        .column("d", DataTypes.BIGINT())
                        .primaryKey("a")
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .kvFormat(KvFormat.COMPACTED)
                        .logFormat(LogFormat.COMPACTED)
                        .build();
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_pk_compacted_upsert_poll");
        createTable(tablePath, tableDescriptor, false);

        int expectedSize = 30;
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            for (int i = 0; i < expectedSize; i++) {
                String value = i % 2 == 0 ? "hello, friend" + i : null;
                GenericRow r = row(i, 100, value, i * 10L);
                upsertWriter.upsert(r);
                if (i % 10 == 0) {
                    upsertWriter.flush();
                }
            }
            upsertWriter.flush();

            // normal scan
            try (LogScanner logScanner = createLogScanner(table)) {
                subscribeFromBeginning(logScanner, table);
                int count = 0;
                while (count < expectedSize) {
                    ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                    for (ScanRecord scanRecord : scanRecords) {
                        assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.INSERT);
                        InternalRow rr = scanRecord.getRow();
                        assertThat(rr.getFieldCount()).isEqualTo(4);
                        assertThat(rr.getInt(0)).isEqualTo(count);
                        assertThat(rr.getInt(1)).isEqualTo(100);
                        if (count % 2 == 0) {
                            assertThat(rr.getString(2).toString())
                                    .isEqualTo("hello, friend" + count);
                        } else {
                            assertThat(rr.isNullAt(2)).isTrue();
                        }
                        assertThat(rr.getLong(3)).isEqualTo(count * 10L);
                        count++;
                    }
                }
                assertThat(count).isEqualTo(expectedSize);
            }

            // Creating a projected log scanner for COMPACTED should work
            try (LogScanner scanner = createLogScanner(table, new int[] {0, 2})) {
                subscribeFromBeginning(scanner, table);
                int count = 0;
                while (count < expectedSize) {
                    ScanRecords records = scanner.poll(Duration.ofSeconds(1));
                    for (ScanRecord record : records) {
                        InternalRow row = record.getRow();
                        assertThat(row.getFieldCount()).isEqualTo(2);
                        assertThat(row.getInt(0)).isEqualTo(count);
                        if (count % 2 == 0) {
                            assertThat(row.getString(1).toString())
                                    .isEqualTo("hello, friend" + count);
                        } else {
                            assertThat(row.isNullAt(1)).isTrue();
                        }
                        count++;
                    }
                }
                assertThat(count).isEqualTo(expectedSize);
            }
        }
    }

    @Test
    void testPkUpdateAndDeleteWithCompactedLog() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .kvFormat(KvFormat.COMPACTED)
                        .logFormat(LogFormat.COMPACTED)
                        .build();
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_pk_compacted_update_delete");
        createTable(tablePath, tableDescriptor, false);

        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            // initial insert
            upsertWriter.upsert(row(1, 10));
            upsertWriter.flush();
            // update same key
            upsertWriter.upsert(row(1, 20));
            upsertWriter.flush();
            // delete the key
            upsertWriter.delete(row(1, 20));
            upsertWriter.flush();

            LogScanner scanner = createLogScanner(table);
            subscribeFromBeginning(scanner, table);
            // Expect: +I(1,10), -U(1,10), +U(1,20), -D(1,20)
            ChangeType[] expected = {
                ChangeType.INSERT,
                ChangeType.UPDATE_BEFORE,
                ChangeType.UPDATE_AFTER,
                ChangeType.DELETE
            };
            int seen = 0;
            while (seen < expected.length) {
                ScanRecords recs = scanner.poll(Duration.ofSeconds(1));
                for (ScanRecord r : recs) {
                    assertThat(r.getChangeType()).isEqualTo(expected[seen]);
                    InternalRow row = r.getRow();
                    assertThat(row.getInt(0)).isEqualTo(1);
                    // value field present
                    if (expected[seen] == ChangeType.UPDATE_AFTER
                            || expected[seen] == ChangeType.DELETE) {
                        assertThat(row.getInt(1)).isEqualTo(20);
                    } else {
                        assertThat(row.getInt(1)).isEqualTo(10);
                    }
                    seen++;
                }
            }
            assertThat(seen).isEqualTo(expected.length);
            scanner.close();
        }
    }

    @Test
    void testPkCompactedPollFromLatestNoRecords() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .build();
        TableDescriptor td =
                TableDescriptor.builder()
                        .schema(schema)
                        .kvFormat(KvFormat.COMPACTED)
                        .logFormat(LogFormat.COMPACTED)
                        .build();
        TablePath path = tableNames.tablePath("test_db_1", "test_pk_compacted_latest");
        long tableId = createTable(path, td, false);
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);

        try (Table table = conn.getTable(path)) {
            LogScanner scanner = createLogScanner(table);
            subscribeFromLatestOffset(path, null, null, table, scanner, admin);
            // Now write a few rows and ensure only these are seen
            UpsertWriter upsert = table.newUpsert().createWriter();
            for (int i = 0; i < 5; i++) {
                upsert.upsert(row(i, i));
            }
            upsert.flush();

            int seen = 0;
            while (seen < 5) {
                ScanRecords recs = scanner.poll(Duration.ofSeconds(1));
                for (ScanRecord r : recs) {
                    assertThat(r.getChangeType()).isEqualTo(ChangeType.INSERT);
                    assertThat(r.getRow().getInt(0)).isBetween(0, 4);
                    seen++;
                }
            }

            // delete non-existent key
            upsert.delete(row(42, 0));
            upsert.flush();
            // poll a few times to ensure no accidental records
            int total = 0;
            for (int i = 0; i < 3; i++) {
                total += scanner.poll(Duration.ofSeconds(1)).count();
            }
            assertThat(total).isEqualTo(0);

            scanner.close();
        }
    }

    // ---------------------- Upsert/Delete Result with LogEndOffset tests ----------------------

    @Test
    void testUpsertAndDeleteReturnLogEndOffset() throws Exception {
        // Create a PK table with single bucket for predictable offset tracking
        TablePath tablePath =
                tableNames.tablePath("test_db_1", "test_upsert_delete_log_end_offset");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .primaryKey("a")
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder().schema(schema).distributedBy(1, "a").build();
        createTable(tablePath, tableDescriptor, true);

        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            TableBucket expectedBucket = new TableBucket(table.getTableInfo().getTableId(), 0);

            // First upsert - should return log end offset > 0
            UpsertResult upsertResult1 = upsertWriter.upsert(row(1, "a")).get();
            assertThat(upsertResult1.getBucket()).isEqualTo(expectedBucket);
            assertThat(upsertResult1.getLogEndOffset()).isEqualTo(1);

            // Second upsert - should return higher log end offset
            UpsertResult upsertResult2 = upsertWriter.upsert(row(2, "b")).get();
            assertThat(upsertResult2.getBucket()).isEqualTo(expectedBucket);
            assertThat(upsertResult2.getLogEndOffset()).isEqualTo(2);

            // Update existing key - should return higher log end offset
            UpsertResult upsertResult3 = upsertWriter.upsert(row(1, "aa")).get();
            assertThat(upsertResult3.getBucket()).isEqualTo(expectedBucket);
            assertThat(upsertResult3.getLogEndOffset()).isEqualTo(4);

            // Delete - should return higher log end offset
            DeleteResult deleteResult = upsertWriter.delete(row(1, "aa")).get();
            assertThat(deleteResult.getBucket()).isEqualTo(expectedBucket);
            assertThat(deleteResult.getLogEndOffset()).isEqualTo(5);

            // Verify the data via lookup
            Lookuper lookuper = table.newLookup().createLookuper();
            // key 1 should be deleted
            assertThat(lookupRow(lookuper, row(1))).isNull();
            // key 2 should exist
            assertThat(lookupRow(lookuper, row(2))).isNotNull();
        }
    }

    @Test
    void testBatchedUpsertReturnsSameLogEndOffset() throws Exception {
        // Test that multiple records in the same batch receive the same log end offset
        TablePath tablePath =
                tableNames.tablePath("test_db_1", "test_batched_upsert_log_end_offset");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .primaryKey("a")
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder().schema(schema).distributedBy(1, "a").build();
        long tableId = createTable(tablePath, tableDescriptor, true);

        // Configure small batch size to ensure records are batched together
        Configuration config = new Configuration(clientConf);
        config.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, new MemorySize(1024 * 1024)); // 1MB
        config.set(
                ConfigOptions.CLIENT_WRITER_MAX_INFLIGHT_REQUESTS_PER_BUCKET, 1); // Force batching

        try (Connection connection = ConnectionFactory.createConnection(config);
                Table table = connection.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();

            // Send multiple upserts without waiting - they should be batched
            CompletableFuture<UpsertResult> future1 = upsertWriter.upsert(row(1, "a"));
            CompletableFuture<UpsertResult> future2 = upsertWriter.upsert(row(2, "b"));
            CompletableFuture<UpsertResult> future3 = upsertWriter.upsert(row(3, "c"));

            // Flush to send the batch
            upsertWriter.flush();

            // Get results
            UpsertResult result1 = future1.get();
            UpsertResult result2 = future2.get();
            UpsertResult result3 = future3.get();

            TableBucket expectedBucket = new TableBucket(tableId, 0);
            // All results should have valid bucket and log end offset
            assertThat(result1.getBucket()).isEqualTo(expectedBucket);
            assertThat(result2.getBucket()).isEqualTo(expectedBucket);
            assertThat(result3.getBucket()).isEqualTo(expectedBucket);
            // Records in the same batch should have the same log end offset
            // (since they're sent to the same bucket)
            assertThat(result1.getLogEndOffset()).isEqualTo(3);
            assertThat(result2.getLogEndOffset()).isEqualTo(3);
            assertThat(result3.getLogEndOffset()).isEqualTo(3);
        }
    }

    @Test
    void testRetractAppliesSum() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_retract_sum_table");
        createTable(tablePath, aggSumTableDescriptor(), false);

        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            // accumulate 10 + 5 = 15, then retract the contribution of 5.
            upsertWriter.upsert(row(1, 10L)).get();
            upsertWriter.upsert(row(1, 5L)).get();
            upsertWriter.retract(row(1, 5L)).get();

            Lookuper lookuper = table.newLookup().createLookuper();
            InternalRow result = lookupRow(lookuper, row(1));
            assertThat(result).isNotNull();
            assertThat(result.getLong(1)).isEqualTo(10L);

            upsertWriter.retract(row(2, 5L)).get();
            InternalRow negativeResult = lookupRow(lookuper, row(2));
            assertThat(negativeResult).isNotNull();
            assertThat(negativeResult.getLong(1)).isEqualTo(-5L);

            upsertWriter.upsert(row(2, 5L)).get();
            InternalRow zeroResult = lookupRow(lookuper, row(2));
            assertThat(zeroResult).isNotNull();
            assertThat(zeroResult.getLong(1)).isZero();
        }
    }

    @Test
    void testUpsertAndRetractShareTypedBatch() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "retract_batch");
        createTable(path, aggSumTableDescriptor(), false);
        Configuration config = new Configuration(clientConf);
        config.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofMinutes(1));

        try (Connection connection = ConnectionFactory.createConnection(config);
                Table table = connection.getTable(path)) {
            Lookuper lookup = table.newLookup().createLookuper();
            UpsertWriter writer = table.newUpsert().createWriter();
            CompletableFuture<RetractResult> first = writer.retract(row(1, 2L));
            writer.flush();
            RetractResult firstResult = first.get();
            assertThat(firstResult)
                    .isEqualTo(
                            new RetractResult(
                                    firstResult.getBucket(), firstResult.getLogEndOffset()));
            assertThat(firstResult)
                    .hasSameHashCodeAs(
                            new RetractResult(
                                    firstResult.getBucket(), firstResult.getLogEndOffset()));
            assertThat(firstResult.toString()).contains("RetractResult{");

            CompletableFuture<UpsertResult> upsert = writer.upsert(row(1, 10L));
            CompletableFuture<RetractResult> retract = writer.retract(row(1, 3L));
            writer.flush();
            assertThat(retract.get().getLogEndOffset()).isEqualTo(upsert.get().getLogEndOffset());
            assertThat(lookupRow(lookup, row(1)).getLong(1)).isEqualTo(5L);
        }
    }

    @Test
    void testRetractClientSideValidation() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "overwrite_retract");
        createTable(path, aggSumTableDescriptor(), false);
        try (Table table = conn.getTable(path)) {
            UpsertWriter writer = table.newUpsert().mergeMode(MergeMode.OVERWRITE).createWriter();
            assertThatThrownBy(() -> writer.retract(row(1, 5L)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("RETRACT")
                    .hasMessageContaining("OVERWRITE");
            writer.upsert(row(1, 8L)).get();
            assertThat(lookupRow(table.newLookup().createLookuper(), row(1)).getLong(1))
                    .isEqualTo(8L);
        }
        Configuration nonIdempotentConf = new Configuration(clientConf);
        nonIdempotentConf.set(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE, false);
        try (Connection connection = ConnectionFactory.createConnection(nonIdempotentConf);
                Table table = connection.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            assertThatThrownBy(() -> writer.retract(row(1, 10L)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("client.writer.enable-idempotence");
        }

        TablePath nonAggregationPath = tableNames.tablePath("test_db_1", "retract_non_agg");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("total", DataTypes.BIGINT())
                        .primaryKey("id")
                        .build();
        admin.createTable(
                        nonAggregationPath, TableDescriptor.builder().schema(schema).build(), false)
                .get();
        try (Table table = conn.getTable(nonAggregationPath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            assertThatThrownBy(() -> writer.retract(row(1, 10L)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("AGGREGATION merge engine");
        }
    }

    @Test
    void testMergeMapRetractMissingKeyProducesNoUpdate() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "merge_map_missing_key");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(
                                "attrs",
                                DataTypes.MAP(DataTypes.INT(), DataTypes.INT()),
                                AggFunctions.MERGE_MAP())
                        .primaryKey("id")
                        .build();
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(schema)
                        .property("table.merge-engine", "aggregation")
                        .distributedBy(1)
                        .build(),
                false);
        try (Table table = conn.getTable(path);
                LogScanner scanner = table.newScan().createLogScanner()) {
            scanner.subscribeFromBeginning(0);
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, GenericMap.of(2, 20, 1, 10))).get();
            writer.retract(row(1, GenericMap.of(3, 30))).get();
            Lookuper lookup = table.newLookup().createLookuper();
            assertThat(lookupRow(lookup, row(1)).getMap(1).keyArray().toIntArray())
                    .containsExactlyInAnyOrder(1, 2);
            long end = writer.retract(row(1, GenericMap.of(2, 20))).get().getLogEndOffset();
            InternalRow result = lookupRow(lookup, row(1));
            assertThat(result.getMap(1).keyArray().toIntArray()).containsExactly(1);
            assertThat(result.getMap(1).valueArray().toIntArray()).containsExactly(10);
            List<ChangeType> changes = new ArrayList<>();
            long last = -1;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (last < end - 1 && System.nanoTime() < deadline) {
                for (ScanRecord record : scanner.poll(Duration.ofSeconds(1))) {
                    changes.add(record.getChangeType());
                    last = record.logOffset();
                }
            }
            assertThat(last).isGreaterThanOrEqualTo(end - 1);
            assertThat(changes)
                    .containsExactly(
                            ChangeType.INSERT, ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER);
        }
    }

    @Test
    void testRetractArithmeticFailureIdentifiesRecord() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_retract_arithmetic_failure");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("factor", DataTypes.BIGINT(), AggFunctions.PRODUCT())
                        .primaryKey("id")
                        .build();
        createTable(
                tablePath,
                TableDescriptor.builder()
                        .schema(schema)
                        .property(ConfigOptions.TABLE_MERGE_ENGINE, MergeEngineType.AGGREGATION)
                        .build(),
                false);

        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, 12L)).get();
            TableInfo tableInfo = table.getTableInfo();
            byte[] encodedKey =
                    KeyEncoder.ofPrimaryKeyEncoder(
                                    tableInfo.getRowType(),
                                    tableInfo.getPhysicalPrimaryKeys(),
                                    tableInfo.getTableConfig(),
                                    tableInfo.isDefaultBucketKey())
                            .encodeKey(row(1, 0L));
            assertThatThrownBy(() -> writer.retract(row(1, 0L)).get())
                    .rootCause()
                    .isInstanceOf(InvalidKvMutationException.class)
                    .hasMessageContaining("tableId=" + table.getTableInfo().getTableId())
                    .hasMessageContaining("encoded primary key " + Arrays.toString(encodedKey))
                    .hasMessageContaining("factor")
                    .hasMessageContaining("product");
            assertThat(lookupRow(table.newLookup().createLookuper(), row(1)).getLong(1))
                    .isEqualTo(12L);
        }
    }

    @Test
    void testRetractHonorsPersistedFieldIgnoreRule() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_retract_ignore_field");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("total", DataTypes.BIGINT(), AggFunctions.SUM())
                        .column(
                                "maximum",
                                DataTypes.INT(),
                                AggFunctions.MAX().withIgnoreRetract(true))
                        .primaryKey("id")
                        .build();
        createTable(
                tablePath,
                TableDescriptor.builder()
                        .schema(schema)
                        .property("table.merge-engine", "aggregation")
                        .build(),
                false);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, 100L, 9)).get();
            writer.retract(row(1, 30L, 7)).get();
            InternalRow result = lookupRow(table.newLookup().createLookuper(), row(1));
            assertThat(result.getLong(1)).isEqualTo(70L);
            assertThat(result.getInt(2)).isEqualTo(9);
        }
    }

    /** An aggregation merge engine table with a SUM column, used by the retract tests. */
    private static TableDescriptor aggSumTableDescriptor() {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("total", DataTypes.BIGINT(), AggFunctions.SUM())
                        .primaryKey("id")
                        .build();
        return TableDescriptor.builder()
                .schema(schema)
                .property(ConfigOptions.TABLE_MERGE_ENGINE.key(), "aggregation")
                .build();
    }
}
