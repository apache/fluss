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

package org.apache.fluss.lake.paimon.tiering;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.getter.PartitionGetter;
import org.apache.fluss.client.table.scanner.log.ArrowScanRecords;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.lake.paimon.testutils.FlinkPaimonTieringTestBase;
import org.apache.fluss.lake.paimon.tiering.markdone.PartitionMarkDoneState;
import org.apache.fluss.lake.paimon.tiering.markdone.PartitionMarkDoneStateJsonSerde;
import org.apache.fluss.lake.paimon.utils.PaimonRowAsFlussRow;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ArrowBatchData;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalArray;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.utils.types.Tuple2;

import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.utils.CloseableIterator;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.collectRowsUntilEndWithTimeout;
import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY;
import static org.apache.fluss.lake.paimon.testutils.PaimonTestUtils.adjustToLegacyV1Table;
import static org.apache.fluss.lake.paimon.tiering.markdone.PaimonPartitionMarkDone.MARK_DONE_STATE_PROPERTY;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/** IT case for tiering tables to paimon. */
class PaimonTieringITCase extends FlinkPaimonTieringTestBase {

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setClusterConf(
                            initConfig()
                                    .set(
                                            ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION,
                                            Duration.ofSeconds(1)))
                    .setNumOfTabletServers(3)
                    .build();

    protected static final String DEFAULT_DB = "fluss";

    private static StreamExecutionEnvironment execEnv;
    private static Catalog paimonCatalog;

    private final TestTableNames tableNames = new TestTableNames();

    @BeforeAll
    protected static void beforeAll() {
        FlinkPaimonTieringTestBase.beforeAll(FLUSS_CLUSTER_EXTENSION.getClientConfig());

        execEnv = StreamExecutionEnvironment.getExecutionEnvironment();
        execEnv.setParallelism(2);
        execEnv.enableCheckpointing(1000);
        paimonCatalog = getPaimonCatalog();
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(ints = 2)
    void testSegmentsPerSplit(Integer segmentsPerSplit) throws Exception {
        TablePath path = tableNames.tablePath(DEFAULT_DB, "segments_per_split_" + segmentsPerSplit);
        Map<String, String> options =
                Collections.singletonMap(ConfigOptions.TABLE_DATALAKE_FRESHNESS.key(), "5s");
        TableBucket bucket =
                new TableBucket(createLogTable(path, 1, false, options, Collections.emptyMap()), 0);
        writeRows(path, Collections.singletonList(row(0, "v0")), true);
        JobClient bootstrap = buildTieringJob(execEnv);
        try {
            assertReplicaStatus(bucket, 1);
        } finally {
            bootstrap.cancel().get();
        }
        // The previous round stopped at offset 1 inside the first archived segment.
        writeRows(path, Arrays.asList(row(1, "v1"), row(2, "v2")), true);
        getLeaderReplica(bucket).getLogTablet().roll(Optional.empty());
        writeRows(path, Arrays.asList(row(3, "v3"), row(4, "v4")), true);
        getLeaderReplica(bucket).getLogTablet().roll(Optional.empty());
        writeRows(path, Arrays.asList(row(5, "v5"), row(6, "v6")), true);
        retry(
                Duration.ofMinutes(2),
                () ->
                        assertThat(admin.listRemoteLogManifests(bucket.getTableId(), null).get())
                                .anyMatch(
                                        info ->
                                                info.getTableBucket().equals(bucket)
                                                        && info.getRemoteLogEndOffset() == 5));
        Configuration tieringConfig = new Configuration();
        if (segmentsPerSplit != null) {
            tieringConfig.set(ConfigOptions.LAKE_TIERING_SEGMENTS_PER_SPLIT, segmentsPerSplit);
        }
        JobClient job = buildTieringJob(execEnv, tieringConfig);
        try {
            assertReplicaStatus(bucket, 7);
            writeRows(path, Collections.singletonList(row(7, "v7")), true);
            assertReplicaStatus(bucket, 8);
            checkFlussOffsetsInSnapshot(path, Collections.singletonMap(bucket, 8L));
            FileStoreTable lake =
                    (FileStoreTable)
                            paimonCatalog.getTable(
                                    Identifier.create(path.getDatabaseName(), path.getTableName()));
            List<DataFileMeta> files = new ArrayList<>();
            lake.newReadBuilder()
                    .newScan()
                    .plan()
                    .splits()
                    .forEach(split -> files.addAll(((DataSplit) split).dataFiles()));
            files.sort(Comparator.comparingLong(DataFileMeta::minSequenceNumber));
            assertThat(files)
                    .extracting(DataFileMeta::minSequenceNumber, DataFileMeta::maxSequenceNumber)
                    .containsExactlyElementsOf(
                            segmentsPerSplit != null
                                    ? Arrays.asList(
                                            tuple(0L, 0L),
                                            tuple(1L, 4L),
                                            tuple(5L, 6L),
                                            tuple(7L, 7L))
                                    : Arrays.asList(tuple(0L, 0L), tuple(1L, 6L), tuple(7L, 7L)));
            List<Integer> actual = new ArrayList<>();
            try (CloseableIterator<org.apache.paimon.data.InternalRow> reader =
                    getPaimonRowCloseableIterator(path)) {
                while (reader.hasNext()) {
                    actual.add(reader.next().getInt(0));
                }
            }
            assertThat(actual).containsExactly(0, 1, 2, 3, 4, 5, 6, 7);
        } finally {
            job.cancel().get();
        }
    }

    @Test
    void testTiering() throws Exception {
        // create a pk table, write some records and wait until snapshot finished
        TablePath t1 = TablePath.of(DEFAULT_DB, "pkTable");
        long t1Id = createPkTable(t1);
        TableBucket t1Bucket = new TableBucket(t1Id, 0);
        // write records
        List<InternalRow> rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));
        writeRows(t1, rows, false);
        triggerAndWaitSnapshot(t1Id, 1);

        // then start tiering job
        JobClient jobClient = buildTieringJob(execEnv);

        try {
            // check the status of replica after synced
            assertReplicaStatus(t1Bucket, 3);
            // check data in paimon
            checkDataInPaimonPrimaryKeyTable(t1, rows);
            checkFlussOffsetsInSnapshot(t1, Collections.singletonMap(new TableBucket(t1Id, 0), 3L));

            // then, create another log table
            TablePath t2 = TablePath.of(DEFAULT_DB, "logTable");
            long t2Id = createLogTable(t2);
            TableBucket t2Bucket = new TableBucket(t2Id, 0);
            List<InternalRow> flussRows = new ArrayList<>();
            // write records
            for (int i = 0; i < 10; i++) {
                rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));
                flussRows.addAll(rows);
                // write records
                writeRows(t2, rows, true);
            }
            // check the status of replica after synced;
            // note: we can't update log start offset for unaware bucket mode log table
            assertReplicaStatus(t2Bucket, 30);
            assertThat(getLeaderReplica(t2Bucket).getLogTablet().getLakeMaxTimestamp())
                    .isGreaterThan(-1);

            // check data in paimon
            checkDataInPaimonAppendOnlyTable(t2, flussRows, 0);

            // then write data to the pk tables
            // write records
            rows = Arrays.asList(row(1, "v111"), row(2, "v222"), row(3, "v333"));
            // write records
            writeRows(t1, rows, false);

            // check the status of replica of t2 after synced
            // not check start offset since we won't
            // update start log offset for primary key table
            assertReplicaStatus(t1Bucket, 9);

            checkDataInPaimonPrimaryKeyTable(t1, rows);

            // then create partitioned table and wait partitions are ready
            TablePath partitionedTablePath = TablePath.of(DEFAULT_DB, "partitionedTable");
            Tuple2<Long, TableDescriptor> tableIdAndDescriptor =
                    createPartitionedTable(partitionedTablePath);
            Map<Long, String> partitionNameByIds = waitUntilPartitions(partitionedTablePath);

            // now, write rows into partitioned table
            TableDescriptor partitionedTableDescriptor = tableIdAndDescriptor.f1;
            Map<String, List<InternalRow>> writtenRowsByPartition =
                    writeRowsIntoPartitionedTable(
                            partitionedTablePath, partitionedTableDescriptor, partitionNameByIds);
            long tableId = tableIdAndDescriptor.f0;

            Map<TableBucket, Long> expectedOffsets = new HashMap<>();

            // wait until synced to paimon
            for (Long partitionId : partitionNameByIds.keySet()) {
                TableBucket tableBucket = new TableBucket(tableId, partitionId, 0);
                assertReplicaStatus(tableBucket, 3);
                expectedOffsets.put(tableBucket, 3L);
            }

            // now, let's check data in paimon per partition
            // check data in paimon
            String partitionCol = partitionedTableDescriptor.getPartitionKeys().get(0);
            for (String partitionName : partitionNameByIds.values()) {
                checkDataInPaimonAppendOnlyPartitionedTable(
                        partitionedTablePath,
                        Collections.singletonMap(partitionCol, partitionName),
                        writtenRowsByPartition.get(partitionName),
                        0);
            }
            checkFlussOffsetsInSnapshot(partitionedTablePath, expectedOffsets);
        } finally {
            jobClient.cancel().get();
        }
    }

    @Test
    void testTieringForLegacyTable() throws Exception {
        // FIP-27: verify that tiering still works for a legacy table that carries the three
        // trailing
        // system columns (__bucket, __offset, __timestamp).
        TablePath t = tableNames.tablePath(DEFAULT_DB, "legacyLogTable");
        long tId =
                createTable(
                        t,
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("a", DataTypes.INT())
                                                .column("b", DataTypes.VARIANT())
                                                .build())
                                .distributedBy(1)
                                .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                                .property(
                                        ConfigOptions.TABLE_DATALAKE_FRESHNESS,
                                        Duration.ofMillis(500))
                                .build());

        // turn the freshly created clean table into a legacy table before writing/tiering
        adjustToLegacyV1Table(t, paimonCatalog);

        TableBucket tBucket = new TableBucket(tId, 0);
        List<InternalRow> flussRows = variantRows();
        writeVariantRows(t, flussRows);
        assertPhysicalLayouts(t, flussRows.size());

        JobClient jobClient = buildTieringJob(execEnv);
        try {
            assertReplicaStatus(tBucket, flussRows.size());
            assertThat(getLeaderReplica(tBucket).getLogTablet().getLakeMaxTimestamp())
                    .isGreaterThan(-1);
            // the legacy table keeps the system columns, and the tiered __offset must be correct
            checkDataInPaimonLegacyAppendOnlyTable(t, flussRows, 0);
        } finally {
            jobClient.cancel().get();
        }
    }

    @Test
    void testTieringForNestedVariant() throws Exception {
        TablePath path = tableNames.tablePath(DEFAULT_DB, "nested_variant");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(
                                "items",
                                DataTypes.MAP(
                                        DataTypes.INT(), DataTypes.ARRAY(DataTypes.VARIANT())))
                        .build();
        long tableId =
                createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(schema)
                                .distributedBy(1)
                                .property(ConfigOptions.TABLE_LOG_FORMAT, LogFormat.ARROW)
                                .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                                .property(
                                        ConfigOptions.TABLE_DATALAKE_FRESHNESS,
                                        Duration.ofMillis(500))
                                .build());
        Variant value = Variant.fromJson("{\"x\":1}");
        GenericArray items = new GenericArray(new Object[] {value, null, Variant.ofNull()});
        writeRows(
                path,
                Collections.singletonList(
                        row(1, new GenericMap(Collections.singletonMap(7, items)))),
                true);

        JobClient job = buildTieringJob(execEnv);
        try {
            assertReplicaStatus(new TableBucket(tableId, 0), 1);
            try (CloseableIterator<org.apache.paimon.data.InternalRow> rows =
                    getPaimonRowCloseableIterator(path)) {
                InternalArray values =
                        new PaimonRowAsFlussRow(rows.next()).getMap(1).valueArray().getArray(0);
                assertThat(values.getVariant(0)).isEqualTo(value);
                assertThat(values.isNullAt(1)).isTrue();
                assertThat(values.isNullAt(2)).isFalse();
                assertThat(values.getVariant(2)).isEqualTo(Variant.ofNull());
                assertThat(rows.hasNext()).isFalse();
            }
        } finally {
            job.cancel().get();
        }
    }

    private static Stream<Arguments> tieringAllTypesWriteArgs() {
        return Stream.of(
                Arguments.of(true, LogFormat.ARROW),
                Arguments.of(true, LogFormat.COMPACTED),
                Arguments.of(false, LogFormat.ARROW),
                Arguments.of(false, LogFormat.COMPACTED));
    }

    @ParameterizedTest
    @MethodSource("tieringAllTypesWriteArgs")
    void testTieringForAllTypes(boolean isPrimaryKeyTable, LogFormat logFormat) throws Exception {
        // create a table, write some records and wait until snapshot finished
        TablePath t1 =
                tableNames.tablePath(
                        DEFAULT_DB,
                        (isPrimaryKeyTable ? "pkTableForAllTypes" : "logTableForAllTypes")
                                + "_"
                                + logFormat);
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("c0", DataTypes.STRING())
                        .column("c1", DataTypes.BOOLEAN())
                        .column("c2", DataTypes.TINYINT())
                        .column("c3", DataTypes.SMALLINT())
                        .column("c4", DataTypes.INT())
                        .column("c5", DataTypes.BIGINT())
                        .column("c6", DataTypes.FLOAT())
                        .column("c7", DataTypes.DOUBLE())
                        // decimal not support for partition key
                        .column("c8", DataTypes.DECIMAL(10, 2))
                        .column("c9", DataTypes.CHAR(10))
                        .column("c10", DataTypes.STRING())
                        .column("c11", DataTypes.BYTES())
                        .column("c12", DataTypes.BINARY(5))
                        .column("c13", DataTypes.DATE())
                        .column("c14", DataTypes.TIME(6))
                        .column("c15", DataTypes.TIMESTAMP(6))
                        .column("c16", DataTypes.TIMESTAMP_LTZ(6))
                        .column("c17", DataTypes.VARIANT())
                        .column("c18", DataTypes.VARIANT())
                        .column("c19", DataTypes.VARIANT());
        if (isPrimaryKeyTable) {
            builder.primaryKey(
                    "c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c9", "c10", "c11", "c12",
                    "c13", "c14", "c15", "c16");
        }
        List<String> partitionKeys =
                Arrays.asList(
                        "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c9", "c10", "c11", "c12", "c13",
                        "c14", "c15", "c16");
        TableDescriptor.Builder tableDescriptor =
                TableDescriptor.builder()
                        .schema(builder.build())
                        .distributedBy(1, "c0")
                        .property(ConfigOptions.TABLE_LOG_FORMAT, logFormat)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "true")
                        .property(ConfigOptions.TABLE_DATALAKE_FRESHNESS, Duration.ofMillis(500));
        tableDescriptor.partitionedBy(partitionKeys);
        tableDescriptor.customProperties(Collections.emptyMap());
        tableDescriptor.properties(Collections.emptyMap());
        long t1Id = createTable(t1, tableDescriptor.build());

        // write records
        List<InternalRow> rows =
                Collections.singletonList(
                        row(
                                BinaryString.fromString("v0"),
                                true,
                                (byte) 1,
                                (short) 2,
                                3,
                                4L,
                                5.0f,
                                6.0,
                                Decimal.fromBigDecimal(new BigDecimal("0.09"), 10, 2),
                                BinaryString.fromString("v1"),
                                BinaryString.fromString("v2"),
                                "v3".getBytes(StandardCharsets.UTF_8),
                                new byte[] {1, 2, 3, 4, 5},
                                (int) LocalDate.of(2025, 10, 16).toEpochDay(),
                                (int)
                                        (LocalTime.of(10, 10, 10, 123000000).toNanoOfDay()
                                                / 1_000_000),
                                TimestampNtz.fromLocalDateTime(
                                        LocalDateTime.of(2025, 10, 16, 10, 10, 10, 123000000)),
                                TimestampLtz.fromInstant(Instant.parse("2025-10-16T10:10:10.123Z")),
                                Variant.fromJson("{\"x\":1,\"items\":[null,true]}"),
                                null,
                                Variant.ofNull()));
        writeRows(t1, rows, !isPrimaryKeyTable);

        TableInfo tableInfo = admin.getTableInfo(t1).get();
        List<PartitionInfo> partitionInfos = admin.listPartitionInfos(t1).get();
        assertThat(partitionInfos.size()).isEqualTo(1);
        PartitionGetter partitionGetter =
                new PartitionGetter(tableInfo.getRowType(), partitionKeys);
        String partition = partitionGetter.getPartition(rows.get(0));
        assertThat(partitionInfos.get(0).getPartitionName()).isEqualTo(partition);

        long partitionId = partitionInfos.get(0).getPartitionId();
        TableBucket t1Bucket = new TableBucket(t1Id, partitionId, 0);

        // then start tiering job
        JobClient jobClient = buildTieringJob(execEnv);

        try {
            // check the status of replica after synced
            assertReplicaStatus(t1Bucket, 1);

            // check data in paimon
            Iterator<org.apache.paimon.data.InternalRow> paimonRowIterator =
                    getPaimonRowCloseableIterator(t1);
            for (InternalRow expectedRow : rows) {
                org.apache.paimon.data.InternalRow row = paimonRowIterator.next();
                assertThat(row.getString(0).toString())
                        .isEqualTo(expectedRow.getString(0).toString());
                assertThat(row.getBoolean(1)).isEqualTo(expectedRow.getBoolean(1));
                assertThat(row.getByte(2)).isEqualTo(expectedRow.getByte(2));
                assertThat(row.getShort(3)).isEqualTo(expectedRow.getShort(3));
                assertThat(row.getInt(4)).isEqualTo(expectedRow.getInt(4));
                assertThat(row.getLong(5)).isEqualTo(expectedRow.getLong(5));
                assertThat(row.getFloat(6)).isEqualTo(expectedRow.getFloat(6));
                assertThat(row.getDouble(7)).isEqualTo(expectedRow.getDouble(7));
                assertThat(row.getDecimal(8, 10, 2).toBigDecimal())
                        .isEqualTo(expectedRow.getDecimal(8, 10, 2).toBigDecimal());
                assertThat(row.getString(9).toString())
                        .isEqualTo(expectedRow.getString(9).toString());
                assertThat(row.getString(10).toString())
                        .isEqualTo(expectedRow.getString(10).toString());
                assertThat(row.getBinary(11)).isEqualTo(expectedRow.getBytes(11));
                assertThat(row.getBinary(12)).isEqualTo(expectedRow.getBinary(12, 5));
                assertThat(row.getInt(13)).isEqualTo(expectedRow.getInt(13));
                assertThat(row.getInt(14)).isEqualTo(expectedRow.getInt(14));
                assertThat(row.getTimestamp(15, 6).getMillisecond())
                        .isEqualTo(expectedRow.getTimestampNtz(15, 6).getMillisecond());
                assertThat(row.getTimestamp(16, 6).getMillisecond())
                        .isEqualTo(expectedRow.getTimestampLtz(16, 6).getEpochMillisecond());

                PaimonRowAsFlussRow variantRow = new PaimonRowAsFlussRow(row);
                assertThat(variantRow.getVariant(17)).isEqualTo(expectedRow.getVariant(17));
                assertThat(variantRow.isNullAt(18)).isTrue();
                assertThat(variantRow.isNullAt(19)).isFalse();
                assertThat(variantRow.getVariant(19)).isEqualTo(Variant.ofNull());

                checkFlussOffsetsInSnapshot(t1, Collections.singletonMap(t1Bucket, 1L));
            }
        } finally {
            jobClient.cancel().get();
        }
    }

    @Test
    void testTieringForAlterTable() throws Exception {
        TablePath t1 = TablePath.of(DEFAULT_DB, "pkTableAlter");
        Map<String, String> tableProperties = new HashMap<>();
        tableProperties.put(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "false");

        long t1Id = createPkTable(t1, 1, tableProperties, Collections.emptyMap());

        TableChange.SetOption setOption =
                TableChange.set(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "true");
        List<TableChange> changes = Collections.singletonList(setOption);
        admin.alterTable(t1, changes, false).get();

        TableBucket t1Bucket = new TableBucket(t1Id, 0);

        // write records
        List<InternalRow> rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));
        writeRows(t1, rows, false);
        triggerAndWaitSnapshot(t1Id, 1);

        // then start tiering job
        JobClient jobClient = buildTieringJob(execEnv);

        try {
            // check the status of replica after synced
            assertReplicaStatus(t1Bucket, 3);
            // check data in paimon
            checkDataInPaimonPrimaryKeyTable(t1, rows);
            checkFlussOffsetsInSnapshot(t1, Collections.singletonMap(t1Bucket, 3L));

            // then, create another log table
            TablePath t2 = TablePath.of(DEFAULT_DB, "logTableAlter");

            Map<String, String> logTableProperties = new HashMap<>();
            logTableProperties.put(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "false");
            long t2Id = createLogTable(t2, 1, false, logTableProperties, Collections.emptyMap());
            // enable lake
            admin.alterTable(t2, changes, false).get();

            TableBucket t2Bucket = new TableBucket(t2Id, 0);
            List<InternalRow> flussRows = new ArrayList<>();
            // write records
            for (int i = 0; i < 10; i++) {
                rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));
                flussRows.addAll(rows);
            }
            // write records
            writeRows(t2, flussRows, true);
            // check the status of replica after synced;
            // note: we can't update log start offset for unaware bucket mode log table
            assertReplicaStatus(t2Bucket, 30);

            // check data in paimon
            checkDataInPaimonAppendOnlyTable(t2, flussRows, 0);

            // then write data to the pk tables
            // write records
            rows = Arrays.asList(row(1, "v111"), row(2, "v222"), row(3, "v333"));
            // write records
            writeRows(t1, rows, false);

            // check the status of replica of t2 after synced
            // not check start offset since we won't
            // update start log offset for primary key table
            assertReplicaStatus(t1Bucket, 9);

            checkDataInPaimonPrimaryKeyTable(t1, rows);

            // then create partitioned table and wait partitions are ready
            TablePath partitionedTablePath = TablePath.of(DEFAULT_DB, "partitionedTableAlter");
            Map<String, String> partitionTableProperties = new HashMap<>();
            partitionTableProperties.put(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "false");

            Tuple2<Long, TableDescriptor> tableIdAndDescriptor =
                    createPartitionedTable(
                            partitionedTablePath, partitionTableProperties, Collections.emptyMap());

            admin.alterTable(partitionedTablePath, changes, false).get();

            Map<Long, String> partitionNameByIds = waitUntilPartitions(partitionedTablePath);

            // now, write rows into partitioned table
            TableDescriptor partitionedTableDescriptor = tableIdAndDescriptor.f1;
            Map<String, List<InternalRow>> writtenRowsByPartition =
                    writeRowsIntoPartitionedTable(
                            partitionedTablePath, partitionedTableDescriptor, partitionNameByIds);
            long tableId = tableIdAndDescriptor.f0;

            // wait until synced to paimon
            Map<TableBucket, Long> expectedOffset = new HashMap<>();
            for (Long partitionId : partitionNameByIds.keySet()) {
                TableBucket tableBucket = new TableBucket(tableId, partitionId, 0);
                assertReplicaStatus(tableBucket, 3);
                expectedOffset.put(tableBucket, 3L);
            }

            // now, let's check data in paimon per partition
            // check data in paimon
            String partitionCol = partitionedTableDescriptor.getPartitionKeys().get(0);
            for (String partitionName : partitionNameByIds.values()) {
                checkDataInPaimonAppendOnlyPartitionedTable(
                        partitionedTablePath,
                        Collections.singletonMap(partitionCol, partitionName),
                        writtenRowsByPartition.get(partitionName),
                        0);
            }

            checkFlussOffsetsInSnapshot(partitionedTablePath, expectedOffset);
        } finally {
            jobClient.cancel().get();
        }
    }

    @Test
    void testTieringCompactsDvTableAndCleansOldSnapshots() throws Exception {
        TablePath t1 = TablePath.of(DEFAULT_DB, "pkTableWithDv");
        Map<String, String> paimonOptions = new HashMap<>();
        paimonOptions.put("paimon.deletion-vectors.enabled", "true");
        // Small test writes do not reliably trigger auto-compaction. Force a COMPACT on each
        // tiering commit so this test can verify cleanup of the previous Fluss snapshot.
        paimonOptions.put("paimon." + CoreOptions.COMMIT_FORCE_COMPACT.key(), "true");
        long t1Id =
                createPkTable(
                        t1,
                        Collections.singletonMap("table.datalake.auto-compaction", "true"),
                        paimonOptions);
        // write records
        List<InternalRow> rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));
        writeRows(t1, rows, false);
        triggerAndWaitSnapshot(t1Id, 1);

        // then start tiering job
        JobClient jobClient = buildTieringJob(execEnv);
        try {
            TableBucket bucket = new TableBucket(t1Id, 0);
            // check the status of replica after synced
            assertReplicaStatus(bucket, 3);
            // check data in paimon
            checkDataInPaimonPrimaryKeyTable(t1, rows);

            FileStoreTable paimonTable =
                    (FileStoreTable)
                            paimonCatalog.getTable(
                                    Identifier.create(t1.getDatabaseName(), t1.getTableName()));
            long previousCompactId =
                    assertTieringCompactAndSingleZkSnapshot(t1, t1Id, bucket, paimonTable, 3L);

            // Repeated tiering commits must discard the old Fluss snapshot metadata from ZK.
            for (int round = 2; round <= 3; round++) {
                rows =
                        Arrays.asList(
                                row(1, "v" + round + "1"),
                                row(2, "v" + round + "2"),
                                row(3, "v" + round + "3"));
                writeRows(t1, rows, false);
                // Each update writes UPDATE_BEFORE and UPDATE_AFTER records.
                long expectedOffset = 3L + (round - 1) * 6L;
                assertReplicaStatus(bucket, expectedOffset);
                checkDataInPaimonPrimaryKeyTable(t1, rows);

                long compactId =
                        assertTieringCompactAndSingleZkSnapshot(
                                t1, t1Id, bucket, paimonTable, expectedOffset);
                // Each new COMPACT must replace the previously registered Fluss snapshot;
                // otherwise the LakeTable snapshot list in ZK would keep growing.
                assertThat(compactId).isGreaterThan(previousCompactId);
                long oldSnapshotId = previousCompactId;
                assertThatThrownBy(() -> admin.getLakeSnapshot(t1, oldSnapshotId).get())
                        .rootCause()
                        .isInstanceOf(LakeTableSnapshotNotExistException.class);
                previousCompactId = compactId;
            }
        } finally {
            jobClient.cancel().get();
        }
    }

    private long assertTieringCompactAndSingleZkSnapshot(
            TablePath tablePath,
            long tableId,
            TableBucket bucket,
            FileStoreTable paimonTable,
            long expectedOffset)
            throws Exception {
        Snapshot compact = paimonTable.snapshotManager().latestSnapshot();
        assertThat(compact.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        LakeSnapshot readable = admin.getReadableLakeSnapshot(tablePath).get();
        assertThat(readable.getSnapshotId()).isEqualTo(compact.id());
        assertThat(readable.getTableBucketsOffset()).containsEntry(bucket, expectedOffset);
        assertThat(
                        FLUSS_CLUSTER_EXTENSION
                                .getZooKeeperClient()
                                .getLakeTable(tableId)
                                .get()
                                .getLakeSnapshotMetadatas())
                .extracting(LakeTable.LakeSnapshotMetadata::getSnapshotId)
                .containsExactly(compact.id());
        return compact.id();
    }

    private Tuple2<Long, TableDescriptor> createPartitionedTable(TablePath partitionedTablePath)
            throws Exception {
        return createPartitionedTable(
                partitionedTablePath, Collections.emptyMap(), Collections.emptyMap());
    }

    private Tuple2<Long, TableDescriptor> createPartitionedTable(
            TablePath partitionedTablePath,
            Map<String, String> properties,
            Map<String, String> customProperties)
            throws Exception {
        TableDescriptor partitionedTableDescriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("name", DataTypes.STRING())
                                        .column("date", DataTypes.STRING())
                                        .build())
                        .partitionedBy("date")
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                        .property(
                                ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT,
                                AutoPartitionTimeUnit.YEAR)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FRESHNESS, Duration.ofMillis(500))
                        .properties(properties)
                        .customProperties(customProperties)
                        .build();
        return Tuple2.of(
                createTable(partitionedTablePath, partitionedTableDescriptor),
                partitionedTableDescriptor);
    }

    private void checkDataInPaimonAppendOnlyTable(
            TablePath tablePath, List<InternalRow> expectedRows, long startingOffset)
            throws Exception {
        Iterator<org.apache.paimon.data.InternalRow> paimonRowIterator =
                getPaimonRowCloseableIterator(tablePath);
        Iterator<InternalRow> flussRowIterator = expectedRows.iterator();
        while (paimonRowIterator.hasNext()) {
            org.apache.paimon.data.InternalRow row = paimonRowIterator.next();
            InternalRow flussRow = flussRowIterator.next();
            assertThat(row.getInt(0)).isEqualTo(flussRow.getInt(0));
            assertThat(row.getString(1).toString()).isEqualTo(flussRow.getString(1).toString());
            // FIP-27: a clean lake table only stores user columns, so the Paimon row has exactly
            // the same field count as the expected Fluss row (no trailing
            // __bucket/__offset/__timestamp columns).
            assertThat(row.getFieldCount()).isEqualTo(flussRow.getFieldCount());
        }
        assertThat(flussRowIterator.hasNext()).isFalse();
    }

    private void checkDataInPaimonLegacyAppendOnlyTable(
            TablePath tablePath, List<InternalRow> expectedRows, long startingOffset)
            throws Exception {
        Iterator<org.apache.paimon.data.InternalRow> paimonRowIterator =
                getPaimonRowCloseableIterator(tablePath);
        Iterator<InternalRow> flussRowIterator = expectedRows.iterator();
        while (paimonRowIterator.hasNext()) {
            org.apache.paimon.data.InternalRow row = paimonRowIterator.next();
            InternalRow flussRow = flussRowIterator.next();
            assertThat(row.getInt(0)).isEqualTo(flussRow.getInt(0));
            assertThat(row.isNullAt(1)).isEqualTo(flussRow.isNullAt(1));
            if (!flussRow.isNullAt(1)) {
                assertThat(new PaimonRowAsFlussRow(row).getVariant(1))
                        .isEqualTo(flussRow.getVariant(1));
            }
            // A legacy table keeps the two business columns plus the three trailing system columns
            // __bucket/__offset/__timestamp, so the tiered offset is stored at fieldCount - 2.
            assertThat(row.getFieldCount()).isEqualTo(flussRow.getFieldCount() + 3);
            int offsetIndex = row.getFieldCount() - 2;
            assertThat(row.getLong(offsetIndex)).isEqualTo(startingOffset++);
        }
        assertThat(flussRowIterator.hasNext()).isFalse();
    }

    private void checkDataInPaimonAppendOnlyPartitionedTable(
            TablePath tablePath,
            Map<String, String> partitionSpec,
            List<InternalRow> expectedRows,
            long startingOffset)
            throws Exception {
        Iterator<org.apache.paimon.data.InternalRow> paimonRowIterator =
                getPaimonRowCloseableIterator(tablePath, partitionSpec);
        Iterator<InternalRow> flussRowIterator = expectedRows.iterator();
        while (paimonRowIterator.hasNext()) {
            org.apache.paimon.data.InternalRow row = paimonRowIterator.next();
            InternalRow flussRow = flussRowIterator.next();
            assertThat(row.getInt(0)).isEqualTo(flussRow.getInt(0));
            assertThat(row.getString(1).toString()).isEqualTo(flussRow.getString(1).toString());
            assertThat(row.getString(2).toString()).isEqualTo(flussRow.getString(2).toString());
            // FIP-27: a clean lake table only stores user columns, so the Paimon row has exactly
            // the same field count as the expected Fluss row (no trailing
            // __bucket/__offset/__timestamp columns).
            assertThat(row.getFieldCount()).isEqualTo(flussRow.getFieldCount());
        }
        assertThat(flussRowIterator.hasNext()).isFalse();
    }

    private CloseableIterator<org.apache.paimon.data.InternalRow> getPaimonRowCloseableIterator(
            TablePath tablePath, Map<String, String> partitionSpec) throws Exception {
        Identifier tableIdentifier =
                Identifier.create(tablePath.getDatabaseName(), tablePath.getTableName());

        FileStoreTable table = (FileStoreTable) paimonCatalog.getTable(tableIdentifier);

        RecordReader<org.apache.paimon.data.InternalRow> reader =
                table.newRead()
                        .createReader(
                                table.newReadBuilder()
                                        .withPartitionFilter(partitionSpec)
                                        .newScan()
                                        .plan());
        return reader.toCloseableIterator();
    }

    @Test
    void testTieringWithAddColumn() throws Exception {
        // Test ADD COLUMN during tiering with "Lake First" strategy

        // 1. Create a datalake enabled table with initial schema (c1: INT, c2: STRING)
        TablePath tablePath = TablePath.of(DEFAULT_DB, "addColumnTable");
        long tableId = createLogTable(tablePath);
        TableBucket tableBucket = new TableBucket(tableId, 0);

        // 2. Write initial data before ADD COLUMN
        List<InternalRow> initialRows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));
        writeRows(tablePath, initialRows, true);

        // 3. Start tiering job
        JobClient jobClient = buildTieringJob(execEnv);

        try {
            // 4. Wait for initial data to be tiered
            assertReplicaStatus(tableBucket, 3);

            // 5. Execute ADD COLUMN (c3: INT, nullable)
            List<TableChange> addColumnChanges =
                    Collections.singletonList(
                            TableChange.addColumn(
                                    "c3",
                                    DataTypes.INT(),
                                    "new column",
                                    TableChange.ColumnPosition.last()));
            admin.alterTable(tablePath, addColumnChanges, false).get();

            // 6. Write more data after ADD COLUMN (with new column value)
            // schema now has 3 business columns (c1, c2, c3), so provide value for the new column
            List<InternalRow> newRows =
                    Arrays.asList(row(4, "v4", 40), row(5, "v5", 50), row(6, "v6", 60));
            writeRows(tablePath, newRows, true);

            // 7. Wait for new data to be tiered
            assertReplicaStatus(tableBucket, 6);

            // 8. Verify Paimon table has the new column with exact field names and order
            Identifier tableIdentifier =
                    Identifier.create(tablePath.getDatabaseName(), tablePath.getTableName());
            FileStoreTable paimonTable = (FileStoreTable) paimonCatalog.getTable(tableIdentifier);
            List<String> fieldNames = paimonTable.rowType().getFieldNames();

            // FIP-27: a clean lake table only stores user columns, in order: a, b, c3.
            assertThat(fieldNames).containsExactly("a", "b", "c3");

            // 9. Verify both schema evolution and data correctness
            // For initial rows (before ADD COLUMN), c3 should be NULL
            // For new rows (after ADD COLUMN), c3 should have the provided values
            List<InternalRow> expectedRows = new ArrayList<>();
            // Initial rows with NULL for c3
            expectedRows.add(row(1, "v1", null));
            expectedRows.add(row(2, "v2", null));
            expectedRows.add(row(3, "v3", null));
            // New rows with c3 values
            expectedRows.add(row(4, "v4", 40));
            expectedRows.add(row(5, "v5", 50));
            expectedRows.add(row(6, "v6", 60));

            checkDataInPaimonAppendOnlyTable(tablePath, expectedRows, 0);

        } finally {
            jobClient.cancel().get();
        }
    }

    @Override
    protected FlussClusterExtension getFlussClusterExtension() {
        return FLUSS_CLUSTER_EXTENSION;
    }

    @Test
    void testPartitionMarkDone() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "markDoneTable");
        Map<String, String> customProperties = new HashMap<>();
        customProperties.put("paimon.partition.idle-time-to-done", "1 s");
        customProperties.put("paimon.partition.time-interval", "1 d");
        customProperties.put("paimon.snapshot.num-retained.min", "1");
        customProperties.put("paimon.snapshot.num-retained.max", "1");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("a", DataTypes.INT())
                                        .column("b", DataTypes.STRING())
                                        .column("c", DataTypes.STRING())
                                        .build())
                        .partitionedBy("c")
                        .distributedBy(1, "a")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "true")
                        .property(ConfigOptions.TABLE_DATALAKE_AUTO_EXPIRE_SNAPSHOT, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FRESHNESS, Duration.ofMillis(500))
                        .customProperties(customProperties)
                        .build();
        long tableId = createTable(tablePath, descriptor);
        String partition = "2024-01-01";
        admin.createPartition(
                        tablePath,
                        new PartitionSpec(Collections.singletonMap("c", partition)),
                        false)
                .get();
        long partitionId =
                waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), tablePath, 1)
                        .keySet()
                        .iterator()
                        .next();
        writeRows(
                tablePath,
                Arrays.asList(
                        row(1, "v1", partition), row(2, "v2", partition), row(3, "v3", partition)),
                true);

        // mark-done must also be enabled at the job level (disabled by default)
        Configuration lakeTieringConfig = new Configuration();
        lakeTieringConfig.set(ConfigOptions.LAKE_TIERING_PARTITION_MARK_DONE_ENABLED, true);
        JobClient jobClient = buildTieringJob(execEnv, lakeTieringConfig);
        try {
            // the partition data is tiered, then the empty tiering round marks the idle
            // partition done with a properties-only snapshot writing the _SUCCESS file
            java.io.File successFile =
                    new java.io.File(
                            warehousePath,
                            String.format(
                                    "%s.db/%s/c=%s/_SUCCESS",
                                    DEFAULT_DB, tablePath.getTableName(), partition));
            retry(Duration.ofMinutes(2), () -> assertThat(successFile).exists());

            FileStoreTable table =
                    (FileStoreTable)
                            paimonCatalog.getTable(
                                    Identifier.create(DEFAULT_DB, tablePath.getTableName()));
            retry(
                    Duration.ofMinutes(1),
                    () -> {
                        Snapshot snapshot = table.snapshotManager().latestSnapshot();
                        assertThat(snapshot).isNotNull();
                        Map<String, String> properties = snapshot.properties();
                        // the properties-only snapshot carries over the bucket offsets and
                        // holds the mark-done state: initialized and nothing pending
                        assertThat(properties)
                                .containsKey(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY)
                                .containsKey(MARK_DONE_STATE_PROPERTY);
                        PartitionMarkDoneState state =
                                PartitionMarkDoneStateJsonSerde.fromJson(
                                        properties.get(MARK_DONE_STATE_PROPERTY));
                        assertThat(state.isInitialized()).isTrue();
                        assertThat(state.getTrackedPartitionLastUpdateTimes()).isEmpty();
                        // the properties-only snapshot is committed back to Fluss
                        assertThat(admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId())
                                .isEqualTo(snapshot.id());
                        LakeSnapshot readable = admin.getReadableLakeSnapshot(tablePath).get();
                        assertThat(readable.getSnapshotId()).isEqualTo(snapshot.id());
                        assertThat(readable.getTableBucketsOffset())
                                .containsEntry(new TableBucket(tableId, partitionId, 0), 3L);
                        assertThat(snapshot.id()).isGreaterThan(1);
                        assertThat(table.snapshotManager().snapshotExists(snapshot.id() - 1))
                                .isFalse();
                    });

            // late data: tiering still works after the properties-only snapshot, and the
            // partition is re-tracked then marked done again
            long snapshotBeforeLateData = table.snapshotManager().latestSnapshot().id();
            assertThat(successFile.delete()).isTrue();
            writeRows(
                    tablePath,
                    Arrays.asList(row(4, "v4", partition), row(5, "v5", partition)),
                    true);
            assertReplicaStatus(new TableBucket(tableId, partitionId, 0), 5);
            retry(
                    Duration.ofMinutes(2),
                    () -> {
                        Snapshot snapshot = table.snapshotManager().latestSnapshot();
                        assertThat(snapshot).isNotNull();
                        assertThat(snapshot.id()).isGreaterThan(snapshotBeforeLateData);
                        assertThat(snapshot.properties()).containsKey(MARK_DONE_STATE_PROPERTY);
                        PartitionMarkDoneState state =
                                PartitionMarkDoneStateJsonSerde.fromJson(
                                        snapshot.properties().get(MARK_DONE_STATE_PROPERTY));
                        assertThat(state.getTrackedPartitionLastUpdateTimes()).isEmpty();
                        assertThat(successFile).exists();
                        assertThat(admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId())
                                .isEqualTo(snapshot.id());
                        LakeSnapshot readable = admin.getReadableLakeSnapshot(tablePath).get();
                        assertThat(readable.getSnapshotId()).isEqualTo(snapshot.id());
                        assertThat(readable.getTableBucketsOffset())
                                .containsEntry(new TableBucket(tableId, partitionId, 0), 5L);
                    });
        } finally {
            jobClient.cancel().get();
        }

        // Keep these rows in Fluss so the query must combine the maintenance snapshot and log.
        writeRows(tablePath, Arrays.asList(row(6, "v6", partition), row(7, "v7", partition)), true);
        TableEnvironment tableEnvironment =
                TableEnvironment.create(EnvironmentSettings.inBatchMode());
        tableEnvironment.getConfig().set("parallelism.default", "2");
        tableEnvironment.executeSql(
                String.format(
                        "CREATE CATALOG fluss_catalog WITH ('type' = 'fluss', 'bootstrap.servers' = '%s')",
                        String.join(",", clientConf.get(ConfigOptions.BOOTSTRAP_SERVERS))));
        tableEnvironment.useCatalog("fluss_catalog");
        tableEnvironment.useDatabase(DEFAULT_DB);
        assertThat(
                        collectRowsUntilEndWithTimeout(
                                tableEnvironment
                                        .executeSql("SELECT * FROM " + tablePath.getTableName())
                                        .collect()))
                .containsExactlyInAnyOrder(
                        "+I[1, v1, 2024-01-01]",
                        "+I[2, v2, 2024-01-01]",
                        "+I[3, v3, 2024-01-01]",
                        "+I[4, v4, 2024-01-01]",
                        "+I[5, v5, 2024-01-01]",
                        "+I[6, v6, 2024-01-01]",
                        "+I[7, v7, 2024-01-01]");
    }

    private static List<InternalRow> variantRows() {
        GenericVariant independent = GenericVariant.fromJson("{\"x\":9,\"a\":1}");
        List<Variant> values =
                Arrays.asList(
                        null,
                        Variant.ofNull(),
                        Variant.fromJson("{}"),
                        Variant.fromJson("[1,null,{\"x\":true}]"),
                        Variant.ofLong(Long.MIN_VALUE),
                        Variant.ofLong(Long.MAX_VALUE),
                        Variant.fromJson("0.0000000001"),
                        Variant.ofString("text"),
                        new Variant(independent.metadata(), independent.value()));
        List<InternalRow> rows = new ArrayList<>();
        for (int i = 0; i < values.size(); i++) {
            rows.add(GenericRow.of(i, values.get(i)));
        }
        for (String json : Arrays.asList("{\"x\":7}", "{\"x\":\"text\"}")) {
            for (int i = 0; i < 16; i++) {
                rows.add(GenericRow.of(rows.size(), Variant.fromJson(json)));
            }
        }
        return rows;
    }

    private void writeVariantRows(TablePath path, List<InternalRow> rows) throws Exception {
        Configuration conf = new Configuration(clientConf);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, true);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, 4);
        try (Connection writerConnection = ConnectionFactory.createConnection(conf);
                Table table = writerConnection.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int i = 0; i < rows.size(); i++) {
                writer.append(rows.get(i));
                if ((i + 1) % 4 == 0) {
                    writer.flush();
                }
            }
            writer.flush();
        }
    }

    private void assertPhysicalLayouts(TablePath path, int expectedCount) throws Exception {
        Set<String> layouts = new HashSet<>();
        int count = 0;
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        try (Table table = conn.getTable(path);
                LogScannerImpl scanner = (LogScannerImpl) table.newScan().createLogScanner()) {
            scanner.subscribeFromBeginning(0);
            while (count < expectedCount && System.nanoTime() < deadline) {
                try (ArrowScanRecords batches = scanner.pollRecordBatch(Duration.ofSeconds(1))) {
                    for (ArrowBatchData batch : batches) {
                        layouts.add(batch.getVectorSchemaRoot().getSchema().toString());
                        count += batch.getRecordCount();
                    }
                }
            }
        }
        assertThat(count).isEqualTo(expectedCount);
        // Binary-only, integer shredding, and string shredding must all reach the tiering reader.
        assertThat(layouts).hasSizeGreaterThanOrEqualTo(3);
    }
}
