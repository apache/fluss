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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.FetchException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.TestData;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.protocol.FetchLogReadPreference;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA2_ROW_TYPE;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** ITCase for {@link LogScannerImpl} as scan log from remote. */
public class RemoteLogScannerITCase {
    private static final ManualClock MANUAL_CLOCK = new ManualClock(System.currentTimeMillis());

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(3)
                    .setClusterConf(initConfig())
                    .setClock(MANUAL_CLOCK)
                    .build();

    private final TestTableNames tableNames = new TestTableNames();
    private final TablePath data1TablePath = tableNames.tablePath(TestData.DATA1_TABLE_PATH);
    private final TablePath data2TablePath = tableNames.tablePath(TestData.DATA2_TABLE_PATH);

    private Connection conn;
    private Admin admin;

    @BeforeEach
    protected void setup() throws Exception {
        Configuration clientConf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
        conn = ConnectionFactory.createConnection(clientConf);
        admin = conn.getAdmin();
    }

    @Test
    void testScanFromRemote() throws Exception {
        TableDescriptor tableDescriptor =
                TableDescriptor.builder().schema(DATA1_SCHEMA).distributedBy(1).build();
        long tableId = createTable(data1TablePath, tableDescriptor);

        // append a batch of data.
        int recordSize = 20;
        List<GenericRow> expectedRows = new ArrayList<>();
        Table table = conn.getTable(data1TablePath);
        AppendWriter appendWriter = table.newAppend().createWriter();
        for (int i = 0; i < recordSize; i++) {
            GenericRow row = row(i, "aaaaa");
            expectedRows.add(row);
            appendWriter.append(row).get();
        }

        FLUSS_CLUSTER_EXTENSION.waitUntilSomeLogSegmentsCopyToRemote(new TableBucket(tableId, 0));

        // test fetch.
        LogScanner logScanner = table.newScan().createLogScanner();
        logScanner.subscribeFromBeginning(0);
        List<GenericRow> rowList = new ArrayList<>();
        while (rowList.size() < recordSize) {
            ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
            for (ScanRecord scanRecord : scanRecords) {
                assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                InternalRow row = scanRecord.getRow();
                rowList.add(row(row.getInt(0), row.getString(1)));
            }
        }
        assertThat(rowList).hasSize(recordSize);
        assertThat(rowList).containsExactlyInAnyOrderElementsOf(expectedRows);
        logScanner.close();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testRangeStopsRemotePrefetch(int segmentsPerSplit) throws Exception {
        conn.getConfiguration()
                .set(
                        ConfigOptions.CLIENT_SCANNER_LOG_READ_PREFERENCE,
                        FetchLogReadPreference.REMOTE_FIRST);
        TablePath path =
                tableNames.tablePath(
                        "test_db_1", "range_stops_remote_prefetch_" + segmentsPerSplit);
        long tableId =
                createTable(
                        path,
                        TableDescriptor.builder().schema(DATA1_SCHEMA).distributedBy(1).build());
        TableBucket bucket = new TableBucket(tableId, 0);
        LogTablet log = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket).getLogTablet();
        try (Table table = conn.getTable(path);
                LogScannerImpl scanner = (LogScannerImpl) table.newScan().createLogScanner()) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int i = 0; i <= segmentsPerSplit; i++) {
                writer.append(row(i, "a")).get();
                log.roll(Optional.empty());
            }
            waitUntil(
                    () -> log.canFetchFromRemoteLog(segmentsPerSplit),
                    Duration.ofMinutes(1),
                    "Expected a remote segment beyond the split");

            scanner.subscribeRange(bucket, 0L, segmentsPerSplit);
            waitUntil(
                    () ->
                            Long.valueOf(segmentsPerSplit)
                                    .equals(
                                            scanner.poll(Duration.ofSeconds(1))
                                                    .consumedUpToOffset(bucket)),
                    Duration.ofSeconds(10),
                    "Expected to consume the entire split");
            assertThat(scanner.scannerMetricGroup.remoteFetchRequestCount().getCount())
                    .isEqualTo(segmentsPerSplit);
            assertThat(scanner.logFetcher.getCompletedFetchesSize()).isZero();
            assertThat(scanner.scannerMetricGroup.fetchRequestCount().getCount()).isOne();

            scanner.subscribe(0, segmentsPerSplit);
            assertThat(scanner.poll(Duration.ofSeconds(10)).consumedUpToOffset(bucket))
                    .isEqualTo(segmentsPerSplit + 1L);
        }
    }

    @Test
    void testAlterTableLogTtlAffectsFetch() throws Exception {
        TablePath tablePath =
                tableNames.tablePath("test_db_1", "test_alter_table_log_ttl_affects_fetch");
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA)
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_LOG_TTL, Duration.ofDays(30))
                        .build();
        long tableId = createTable(tablePath, tableDescriptor);
        TableBucket tableBucket = new TableBucket(tableId, 0);

        try (Table table = conn.getTable(tablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            int oldRecordSize = 20;
            List<GenericRow> expectedOldRows = new ArrayList<>();
            for (int i = 0; i < oldRecordSize; i++) {
                GenericRow oldRow = row(i, "old_" + i);
                expectedOldRows.add(oldRow);
                appendWriter.append(oldRow).get();
            }
            FLUSS_CLUSTER_EXTENSION.waitUntilSomeLogSegmentsCopyToRemote(tableBucket);

            // assert all the records can be fetched before altering the TTL.
            List<GenericRow> actualOldRows = new ArrayList<>();
            try (LogScanner logScanner = table.newScan().createLogScanner()) {
                logScanner.subscribeFromBeginning(0);
                waitUntil(
                        () -> {
                            for (ScanRecord scanRecord : logScanner.poll(Duration.ofSeconds(1))) {
                                InternalRow actualRow = scanRecord.getRow();
                                actualOldRows.add(row(actualRow.getInt(0), actualRow.getString(1)));
                            }
                            return actualOldRows.size() >= oldRecordSize;
                        },
                        Duration.ofMinutes(1),
                        "Timed out waiting for records appended before altering the TTL.");
            }
            assertThat(actualOldRows).containsExactlyElementsOf(expectedOldRows);

            admin.alterTable(
                            tablePath,
                            Collections.singletonList(
                                    TableChange.set(ConfigOptions.TABLE_LOG_TTL.key(), "1h")),
                            false)
                    .get();
            MANUAL_CLOCK.advanceTime(Duration.ofHours(1).plusMinutes(30));

            // Retry with a fresh scanner until the last record written before the TTL change is
            // unavailable from both local and remote logs.
            retry(
                    Duration.ofMinutes(2),
                    () -> {
                        try (LogScanner expiredLogScanner = table.newScan().createLogScanner()) {
                            expiredLogScanner.subscribe(0, oldRecordSize - 1L);
                            assertThatThrownBy(() -> expiredLogScanner.poll(Duration.ofSeconds(1)))
                                    .isInstanceOf(FetchException.class)
                                    .hasMessageContaining("is out of range");
                        }
                    });
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"INDEXED", "ARROW"})
    void testScanFromRemoteAndProject(String format) throws Exception {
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
                        .distributedBy(1)
                        .logFormat(LogFormat.fromString(format))
                        .build();
        long tableId = createTable(data1TablePath, tableDescriptor);

        // append a batch of data.
        Table table = conn.getTable(data1TablePath);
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

        FLUSS_CLUSTER_EXTENSION.waitUntilSomeLogSegmentsCopyToRemote(new TableBucket(tableId, 0));

        // test fetch.
        LogScanner logScanner = createLogScanner(table, new int[] {0, 2});
        logScanner.subscribeFromBeginning(0);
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
        logScanner.subscribeFromBeginning(0);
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

    @Test
    void testPartitionTableFetchFromRemote() throws Exception {
        final Schema data2NonPkSchema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .withComment("a is first column")
                        .column("b", DataTypes.STRING())
                        .withComment("b is second column")
                        .column("c", DataTypes.STRING())
                        .withComment("c is adding column")
                        .build();
        final TablePath tablePath = data2TablePath;

        TableDescriptor partitionTableDescriptor =
                TableDescriptor.builder()
                        .schema(data2NonPkSchema)
                        .distributedBy(1)
                        .partitionedBy("c")
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                        .property(
                                ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT,
                                AutoPartitionTimeUnit.YEAR)
                        .build();
        long tableId = createTable(tablePath, partitionTableDescriptor);
        Map<String, Long> partitionIdByNames =
                FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(tablePath);
        Table table = conn.getTable(tablePath);
        AppendWriter appendWriter = table.newAppend().createWriter();
        int recordsPerPartition = 5;
        Map<Long, List<InternalRow>> expectPartitionAppendRows = new HashMap<>();
        for (String partition : partitionIdByNames.keySet()) {
            for (int i = 0; i < recordsPerPartition; i++) {
                GenericRow row = row(i, "aaaab" + i, partition);
                appendWriter.append(row).get();
                expectPartitionAppendRows
                        .computeIfAbsent(partitionIdByNames.get(partition), k -> new ArrayList<>())
                        .add(row);
            }
        }

        for (long id : partitionIdByNames.values()) {
            FLUSS_CLUSTER_EXTENSION.waitUntilSomeLogSegmentsCopyToRemote(
                    new TableBucket(tableId, id, 0));
        }

        ClientToServerITCaseBase.verifyPartitionLogs(
                table, DATA2_ROW_TYPE, expectPartitionAppendRows);
    }

    @AfterEach
    protected void teardown() throws Exception {
        if (admin != null) {
            admin.close();
            admin = null;
        }

        if (conn != null) {
            conn.close();
            conn = null;
        }
    }

    private long createTable(TablePath tablePath, TableDescriptor tableDescriptor)
            throws Exception {
        admin.createDatabase(tablePath.getDatabaseName(), DatabaseDescriptor.EMPTY, false).get();
        admin.createTable(tablePath, tableDescriptor, false).get();
        return admin.getTableInfo(tablePath).get().getTableId();
    }

    private static Configuration initConfig() {
        Configuration conf = new Configuration();
        conf.setInt(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 3);
        // set a shorter interval for testing purpose
        conf.set(ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION, Duration.ofSeconds(1));
        conf.set(ConfigOptions.LOG_RETENTION_CHECK_INTERVAL, Duration.ofSeconds(1));
        conf.set(ConfigOptions.LOG_RETENTION_ROLL_ACTIVE_SEGMENT_ENABLED, true);
        conf.set(ConfigOptions.LOG_SEGMENT_FILE_SIZE, MemorySize.parse("1kb"));
        return conf;
    }

    private static LogScanner createLogScanner(Table table, int[] projectFields) {
        return table.newScan().project(projectFields).createLogScanner();
    }
}
