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

package org.apache.fluss.lake.delta.tiering;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.committer.LakeCommitter.CommitContext;
import org.apache.fluss.lake.delta.DeltaConfig;
import org.apache.fluss.lake.delta.DeltaLakeCatalog;
import org.apache.fluss.lake.delta.testutils.DeltaTestUtils;
import org.apache.fluss.lake.delta.testutils.TestingFailingLogStore;
import org.apache.fluss.lake.lakestorage.TestingLakeCatalogContext;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.GenericRecord;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.PartitionUtils;

import io.delta.kernel.Operation;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.MaxCommitRetryLimitReachedException;
import io.delta.kernel.utils.CloseableIterable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY;
import static org.apache.fluss.lake.delta.testutils.DeltaTestUtils.BUCKET_NUM;
import static org.apache.fluss.lake.delta.testutils.DeltaTestUtils.creatingFlussTable;
import static org.apache.fluss.lake.delta.testutils.DeltaTestUtils.logTableDescriptor;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The UT for tiering to Delta Lake via {@link DeltaLakeTieringFactory}. */
class DeltaTieringTest {

    private static final List<String> PARTITIONS = Arrays.asList("p1", "p2");
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private @TempDir File tempWarehouseDir;
    private Configuration configuration;
    private DeltaLakeTieringFactory tieringFactory;
    private Engine engine;

    @BeforeEach
    void beforeEach() {
        configuration = new Configuration();
        configuration.setString(DeltaConfig.WAREHOUSE, tempWarehouseDir.toString());
        tieringFactory = new DeltaLakeTieringFactory(configuration);
        engine = DeltaConfig.createEngine(configuration);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testTieringWriteTable(boolean isPartitioned) throws Exception {
        TablePath tablePath = TablePath.of("fluss", isPartitioned ? "partitioned" : "log");
        TableInfo tableInfo = createTable(tablePath, isPartitioned);
        String deltaPath = DeltaConfig.tablePath(configuration, tablePath);

        try (LakeCommitter<DeltaWriteResult, DeltaCommittable> committer =
                createLakeCommitter(tablePath, tableInfo)) {
            // the table is just created, nothing is tiered yet
            assertThat(committer.getMissingLakeSnapshot(null)).isNull();
        }

        SimpleVersionedSerializer<DeltaWriteResult> writeResultSerializer =
                tieringFactory.getWriteResultSerializer();
        List<DeltaWriteResult> writeResults = new ArrayList<>();
        List<String> expectedRows = new ArrayList<>();
        List<String> partitions = isPartitioned ? PARTITIONS : Collections.singletonList(null);
        for (int bucket = 0; bucket < BUCKET_NUM; bucket++) {
            for (String partition : partitions) {
                try (LakeWriter<DeltaWriteResult> writer =
                        createLakeWriter(tablePath, bucket, partition, tableInfo)) {
                    for (int i = 0; i < 10; i++) {
                        GenericRow row = genRow(bucket, partition, i);
                        writer.write(new GenericRecord(i, i * 1000L, ChangeType.APPEND_ONLY, row));
                        expectedRows.add(expectedRow(bucket, partition, i));
                    }
                    byte[] serialized = writeResultSerializer.serialize(writer.complete());
                    writeResults.add(
                            writeResultSerializer.deserialize(
                                    writeResultSerializer.getVersion(), serialized));
                }
            }
        }

        long committedVersion = commit(tablePath, tableInfo, writeResults, "offsets-1");
        // version 0 is the table creation
        assertThat(committedVersion).isEqualTo(1L);

        assertThat(DeltaTestUtils.readRows(engine, deltaPath))
                .containsExactlyInAnyOrderElementsOf(expectedRows);
        if (isPartitioned) {
            for (String partition : PARTITIONS) {
                assertThat(Paths.get(deltaPath, "c=" + partition)).isDirectory();
            }
        }

        try (LakeCommitter<DeltaWriteResult, DeltaCommittable> committer =
                createLakeCommitter(tablePath, tableInfo)) {
            CommittedLakeSnapshot missing = committer.getMissingLakeSnapshot(null);
            assertThat(missing).isNotNull();
            assertThat(missing.getLakeSnapshotId()).isEqualTo(1L);
            assertThat(missing.getSnapshotProperties())
                    .containsEntry(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY, "offsets-1");
            assertThat(committer.getMissingLakeSnapshot(0L)).isEqualTo(missing);
            assertThat(committer.getMissingLakeSnapshot(1L)).isNull();
        }
    }

    @Test
    void testEmptyCommitRecordsOffsets() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "empty_commit");
        TableInfo tableInfo = createTable(tablePath, false);

        assertThat(commit(tablePath, tableInfo, Collections.emptyList(), "offsets-1"))
                .isEqualTo(1L);
        assertThat(commit(tablePath, tableInfo, Collections.emptyList(), "offsets-2"))
                .isEqualTo(2L);

        try (LakeCommitter<DeltaWriteResult, DeltaCommittable> committer =
                createLakeCommitter(tablePath, tableInfo)) {
            CommittedLakeSnapshot missing = committer.getMissingLakeSnapshot(1L);
            assertThat(missing).isNotNull();
            assertThat(missing.getLakeSnapshotId()).isEqualTo(2L);
            assertThat(missing.getSnapshotProperties())
                    .containsEntry(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY, "offsets-2");
        }
    }

    @Test
    void testMissingLakeSnapshotSkipsCommitsOfOtherWriters() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "other_writer");
        TableInfo tableInfo = createTable(tablePath, false);
        String deltaPath = DeltaConfig.tablePath(configuration, tablePath);

        assertThat(commit(tablePath, tableInfo, Collections.emptyList(), "offsets-1"))
                .isEqualTo(1L);
        commitAsOtherWriter(deltaPath);
        commitAsOtherWriter(deltaPath);

        try (LakeCommitter<DeltaWriteResult, DeltaCommittable> committer =
                createLakeCommitter(tablePath, tableInfo)) {
            CommittedLakeSnapshot missing = committer.getMissingLakeSnapshot(null);
            assertThat(missing).isNotNull();
            assertThat(missing.getLakeSnapshotId()).isEqualTo(1L);
            assertThat(committer.getMissingLakeSnapshot(1L)).isNull();
        }
    }

    @Test
    void testMissingLakeSnapshotOnTruncatedLog() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "truncated_log");
        TableInfo tableInfo = createTable(tablePath, false);
        String deltaPath = DeltaConfig.tablePath(configuration, tablePath);

        assertThat(commit(tablePath, tableInfo, Collections.emptyList(), "offsets-1"))
                .isEqualTo(1L);
        commitAsOtherWriter(deltaPath);
        commitAsOtherWriter(deltaPath);
        // log cleanup keeps the checkpoint of version 3 and drops the commits before it
        TableManager.loadSnapshot(deltaPath).build(engine).writeCheckpoint(engine);
        DeltaTestUtils.truncateLogBefore(deltaPath, 3L);
        commitAsOtherWriter(deltaPath);

        try (LakeCommitter<DeltaWriteResult, DeltaCommittable> committer =
                createLakeCommitter(tablePath, tableInfo)) {
            // version 1 set the offsets but is gone, so the oldest version left stands in for it
            CommittedLakeSnapshot missing = committer.getMissingLakeSnapshot(null);
            assertThat(missing).isNotNull();
            assertThat(missing.getLakeSnapshotId()).isEqualTo(3L);
            assertThat(missing.getSnapshotProperties())
                    .containsEntry(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY, "offsets-1");
            // the version known to Fluss is gone too, so the same offsets are reported again
            assertThat(committer.getMissingLakeSnapshot(1L)).isEqualTo(missing);
            assertThat(committer.getMissingLakeSnapshot(3L)).isNull();
        }

        assertThat(commit(tablePath, tableInfo, Collections.emptyList(), "offsets-2"))
                .isEqualTo(5L);
        commitAsOtherWriter(deltaPath);
        try (LakeCommitter<DeltaWriteResult, DeltaCommittable> committer =
                createLakeCommitter(tablePath, tableInfo)) {
            CommittedLakeSnapshot missing = committer.getMissingLakeSnapshot(3L);
            assertThat(missing).isNotNull();
            assertThat(missing.getLakeSnapshotId()).isEqualTo(5L);
            assertThat(missing.getSnapshotProperties())
                    .containsEntry(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY, "offsets-2");
            assertThat(committer.getMissingLakeSnapshot(5L)).isNull();
        }
    }

    @Test
    void testMissingLakeSnapshotOnRecreatedTable() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "recreated_table");
        TableInfo tableInfo = createTable(tablePath, false);
        commitAsOtherWriter(DeltaConfig.tablePath(configuration, tablePath));

        try (LakeCommitter<DeltaWriteResult, DeltaCommittable> committer =
                createLakeCommitter(tablePath, tableInfo)) {
            // the Delta table never had the version known to Fluss
            assertThatThrownBy(() -> committer.getMissingLakeSnapshot(1000L))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("was recreated after");
            assertThatThrownBy(() -> committer.getMissingLakeSnapshot(1L))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("was recreated after");
        }
    }

    @Test
    void testCommitFailsWhenOtherEngineChangesSchema() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "schema_changed");
        TableInfo tableInfo = createTable(tablePath, false);
        String deltaPath = DeltaConfig.tablePath(configuration, tablePath);
        assertThat(commit(tablePath, tableInfo, Collections.emptyList(), "offsets-1"))
                .isEqualTo(1L);

        DeltaWriteResult writeResult = writeOneRow(tablePath, tableInfo);
        Path dataFile = Paths.get(URI.create(writeResult.dataFiles().get(0).path()));
        assertThat(dataFile).exists();

        // like ALTER TABLE ... ADD COLUMNS (extra STRING) of Spark, and b becomes an integer
        commitMetadataChange(
                deltaPath,
                metadata -> {
                    ObjectNode schema =
                            (ObjectNode) readTree(metadata.get("schemaString").asText());
                    ArrayNode fields = (ArrayNode) schema.get("fields");
                    ((ObjectNode) fields.get(1)).put("type", "integer");
                    fields.addObject()
                            .put("name", "extra")
                            .put("type", "string")
                            .put("nullable", true)
                            .putObject("metadata");
                    metadata.put("schemaString", schema.toString());
                });

        assertThatThrownBy(
                        () ->
                                commit(
                                        tablePath,
                                        tableInfo,
                                        Collections.singletonList(writeResult),
                                        "offsets-2"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no longer matches the Fluss table")
                .hasMessageContaining("column 'b' is integer, expected string")
                .hasMessageContaining("column 'extra' is unexpected");
        // no commit refers to the data files of the failed round
        assertThat(dataFile).doesNotExist();
    }

    @Test
    void testCommitIgnoresColumnComments() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "column_comments");
        TableInfo tableInfo = createTable(tablePath, false);
        String deltaPath = DeltaConfig.tablePath(configuration, tablePath);

        // like ALTER TABLE ... ALTER COLUMN a COMMENT '...' of Spark
        commentFirstColumn(deltaPath);
        assertThat(
                        commit(
                                tablePath,
                                tableInfo,
                                Collections.singletonList(writeOneRow(tablePath, tableInfo)),
                                "offsets-1"))
                .isEqualTo(2L);
        assertThat(DeltaTestUtils.readRows(engine, deltaPath)).hasSize(1);
    }

    private void commentFirstColumn(String deltaPath) throws IOException {
        commitMetadataChange(
                deltaPath,
                metadata -> {
                    ObjectNode schema =
                            (ObjectNode) readTree(metadata.get("schemaString").asText());
                    ArrayNode fields = (ArrayNode) schema.get("fields");
                    ((ObjectNode) fields.get(0).get("metadata")).put("comment", "user id");
                    metadata.put("schemaString", schema.toString());
                });
    }

    @Test
    void testCommitStopsRetrying() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "commit_retries");
        TableInfo tableInfo = createTable(tablePath, false);
        configuration.setString(
                "io.delta.kernel.logStore.file.impl", TestingFailingLogStore.class.getName());

        assertThatThrownBy(() -> commit(tablePath, tableInfo, Collections.emptyList(), "offsets-1"))
                .isInstanceOf(MaxCommitRetryLimitReachedException.class)
                .hasMessageContaining("maximum number of retries (3)");
    }

    @Test
    void testCommitFailsWhenOtherEngineChangesPartitionColumns() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "partitioning_changed");
        TableInfo tableInfo = createTable(tablePath, false);
        String deltaPath = DeltaConfig.tablePath(configuration, tablePath);
        assertThat(commit(tablePath, tableInfo, Collections.emptyList(), "offsets-1"))
                .isEqualTo(1L);

        commitMetadataChange(deltaPath, metadata -> metadata.putArray("partitionColumns").add("c"));

        assertThatThrownBy(() -> commit(tablePath, tableInfo, Collections.emptyList(), "offsets-2"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "is partitioned by [c], but the Fluss table is partitioned by []");
    }

    @Test
    void testValidateTableRejectsChangedTable() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "validate_changed");
        TableInfo tableInfo = createTable(tablePath, false);
        tieringFactory.validateTable(tableInfo);

        commitMetadataChange(
                DeltaConfig.tablePath(configuration, tablePath),
                metadata -> metadata.putArray("partitionColumns").add("c"));

        assertThatThrownBy(() -> tieringFactory.validateTable(tableInfo))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("is partitioned by [c]");
    }

    @Test
    void testValidateTableRejectsUnwritableTable() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "validate_unwritable");
        TableInfo tableInfo = createTable(tablePath, false);
        // like ALTER TABLE ... ADD CONSTRAINT positive CHECK (a > 0) of Spark
        commitMetadataChange(
                DeltaConfig.tablePath(configuration, tablePath),
                metadata ->
                        ((ObjectNode) metadata.get("configuration"))
                                .put("delta.constraints.positive", "a > 0"));

        assertThatThrownBy(() -> tieringFactory.validateTable(tableInfo))
                .isInstanceOf(KernelException.class)
                .hasMessageContaining("checkConstraints");
    }

    @ParameterizedTest
    @MethodSource("partitionKeyTypes")
    void testTieringTypedPartitionKey(DataType type, Object value, String expected)
            throws Exception {
        TablePath tablePath =
                TablePath.of("fluss", "partition_" + type.getTypeRoot().name().toLowerCase());
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("p", type)
                                        .build())
                        .partitionedBy("p")
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .build();
        TableInfo tableInfo = createTable(tablePath, descriptor);
        // the writer gets the partition as a Fluss partition name
        String partition = PartitionUtils.convertValueOfType(value, type.getTypeRoot());

        List<DeltaWriteResult> writeResults = new ArrayList<>();
        try (LakeWriter<DeltaWriteResult> writer =
                createLakeWriter(tablePath, 0, partition, tableInfo)) {
            for (int i = 0; i < 2; i++) {
                writer.write(
                        new GenericRecord(i, i, ChangeType.APPEND_ONLY, GenericRow.of(i, value)));
            }
            writeResults.add(writer.complete());
        }
        assertThat(commit(tablePath, tableInfo, writeResults, "offsets-1")).isEqualTo(1L);

        // Kernel drops the partition column from the data files and reads it back from the
        // partition value of the add action
        assertThat(DeltaTestUtils.readRows(engine, DeltaConfig.tablePath(configuration, tablePath)))
                .containsExactlyInAnyOrder("+I[0, " + expected + "]", "+I[1, " + expected + "]");
    }

    private static Stream<Arguments> partitionKeyTypes() {
        return Stream.of(
                Arguments.of(DataTypes.CHAR(3), BinaryString.fromString("abc"), "abc"),
                Arguments.of(DataTypes.STRING(), BinaryString.fromString("a b/c"), "a b/c"),
                Arguments.of(DataTypes.BOOLEAN(), true, "true"),
                Arguments.of(DataTypes.TINYINT(), (byte) 7, "7"),
                Arguments.of(DataTypes.SMALLINT(), (short) -3, "-3"),
                Arguments.of(DataTypes.INT(), 42, "42"),
                Arguments.of(DataTypes.BIGINT(), 1234567890123L, "1234567890123"),
                Arguments.of(DataTypes.FLOAT(), 1.5f, "1.5"),
                Arguments.of(DataTypes.DOUBLE(), -2.25d, "-2.25"),
                // days since epoch, 2024-01-15
                Arguments.of(DataTypes.DATE(), 19737, "19737"),
                // microseconds since epoch
                Arguments.of(
                        DataTypes.TIMESTAMP(6),
                        TimestampNtz.fromMicros(1700000000123456L),
                        "1700000000123456"),
                Arguments.of(
                        DataTypes.TIMESTAMP_LTZ(6),
                        TimestampLtz.fromEpochMicros(1700000000123456L),
                        "1700000000123456"));
    }

    @Test
    void testWriteBatchSizeSplitsFiles() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "small_batches");
        TableInfo tableInfo = createTable(tablePath, false);
        configuration.setString(DeltaConfig.WRITE_BATCH_SIZE, "4");
        tieringFactory = new DeltaLakeTieringFactory(configuration);

        DeltaWriteResult writeResult;
        try (LakeWriter<DeltaWriteResult> writer =
                createLakeWriter(tablePath, 0, null, tableInfo)) {
            for (int i = 0; i < 10; i++) {
                writer.write(new GenericRecord(i, i, ChangeType.APPEND_ONLY, genRow(0, null, i)));
            }
            writeResult = writer.complete();
        }
        // 4 + 4 + 2 rows
        assertThat(writeResult.dataFiles()).hasSize(3);

        commit(tablePath, tableInfo, Collections.singletonList(writeResult), "offsets");
        assertThat(DeltaTestUtils.readRows(engine, DeltaConfig.tablePath(configuration, tablePath)))
                .hasSize(10);
    }

    @Test
    void testAbortDeletesWrittenFiles() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "abort");
        TableInfo tableInfo = createTable(tablePath, false);

        DeltaWriteResult writeResult;
        try (LakeWriter<DeltaWriteResult> writer =
                createLakeWriter(tablePath, 0, null, tableInfo)) {
            writer.write(new GenericRecord(0, 0, ChangeType.APPEND_ONLY, genRow(0, null, 0)));
            writeResult = writer.complete();
        }
        assertThat(writeResult.dataFiles()).hasSize(1);
        Path dataFile = Paths.get(java.net.URI.create(writeResult.dataFiles().get(0).path()));
        assertThat(dataFile).exists();

        try (LakeCommitter<DeltaWriteResult, DeltaCommittable> committer =
                createLakeCommitter(tablePath, tableInfo)) {
            committer.abort(committer.toCommittable(Collections.singletonList(writeResult)));
        }
        assertThat(dataFile).doesNotExist();
        assertThat(DeltaTestUtils.readRows(engine, DeltaConfig.tablePath(configuration, tablePath)))
                .isEmpty();
    }

    @Test
    void testCreateFlussTableRejectsTieredTable() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "create_retry");
        TableInfo tableInfo = createTable(tablePath, false);
        commit(
                tablePath,
                tableInfo,
                Collections.singletonList(writeOneRow(tablePath, tableInfo)),
                "offsets-1");

        assertCreateFlussTableRejected(tablePath);
        new DeltaLakeCatalog(configuration)
                .createTable(
                        tablePath,
                        logTableDescriptor(false),
                        new TestingLakeCatalogContext() {
                            @Override
                            public Optional<Long> getCurrentLakeSnapshotId() {
                                return Optional.of(1L);
                            }
                        });
    }

    @Test
    void testCreateFlussTableRejectsTableWithOnlyFlussOffsets() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "only_offsets");
        TableInfo tableInfo = createTable(tablePath, false);
        // an empty round has no data files but still sets the fluss.tiering domain metadata
        commit(tablePath, tableInfo, Collections.emptyList(), "offsets-1");

        assertCreateFlussTableRejected(tablePath);
    }

    @Test
    void testCreateFlussTableRejectsTableWithOnlyDataFiles() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "only_data_files");
        String deltaPath = DeltaConfig.tablePath(configuration, tablePath);
        TableInfo tableInfo = createTable(tablePath, false);
        commit(
                tablePath,
                tableInfo,
                Collections.singletonList(writeOneRow(tablePath, tableInfo)),
                "offsets-1");
        // like a table that another engine filled, without the fluss.tiering domain metadata
        Transaction transaction =
                TableManager.loadSnapshot(deltaPath)
                        .build(engine)
                        .buildUpdateTableTransaction("other-engine", Operation.WRITE)
                        .build(engine);
        transaction.removeDomainMetadata(DeltaConfig.FLUSS_DOMAIN);
        transaction.commit(engine, CloseableIterable.emptyIterable());
        assertThat(
                        TableManager.loadSnapshot(deltaPath)
                                .build(engine)
                                .getDomainMetadata(DeltaConfig.FLUSS_DOMAIN))
                .isEmpty();

        assertCreateFlussTableRejected(tablePath);
    }

    @Test
    void testCreateFlussTableIgnoresColumnComments() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "create_with_comment");
        createTable(tablePath, false);
        String deltaPath = DeltaConfig.tablePath(configuration, tablePath);
        commentFirstColumn(deltaPath);

        new DeltaLakeCatalog(configuration)
                .createTable(tablePath, logTableDescriptor(false), creatingFlussTable());

        assertThat(TableManager.loadSnapshot(deltaPath).build(engine).getVersion()).isEqualTo(1L);
    }

    @Test
    void testCreateFlussTableRejectsUnwritableTable() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "create_unwritable");
        createTable(tablePath, false);
        // like ALTER TABLE ... ADD CONSTRAINT positive CHECK (a > 0) of Spark
        commitMetadataChange(
                DeltaConfig.tablePath(configuration, tablePath),
                metadata ->
                        ((ObjectNode) metadata.get("configuration"))
                                .put("delta.constraints.positive", "a > 0"));

        assertThatThrownBy(
                        () ->
                                new DeltaLakeCatalog(configuration)
                                        .createTable(
                                                tablePath,
                                                logTableDescriptor(false),
                                                creatingFlussTable()))
                .isInstanceOf(TableAlreadyExistException.class)
                .hasMessageContaining("checkConstraints");
    }

    private long commit(
            TablePath tablePath,
            TableInfo tableInfo,
            List<DeltaWriteResult> writeResults,
            String offsets)
            throws Exception {
        SimpleVersionedSerializer<DeltaCommittable> committableSerializer =
                tieringFactory.getCommittableSerializer();
        try (LakeCommitter<DeltaWriteResult, DeltaCommittable> committer =
                createLakeCommitter(tablePath, tableInfo)) {
            DeltaCommittable committable = committer.toCommittable(writeResults);
            committable =
                    committableSerializer.deserialize(
                            committableSerializer.getVersion(),
                            committableSerializer.serialize(committable));
            return committer
                    .commit(
                            committable,
                            new CommitContext(
                                    Collections.singletonMap(
                                            FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY, offsets),
                                    Collections.emptyMap()))
                    .getCommittedSnapshotId();
        }
    }

    /** Commits to the table like another engine, without touching the Fluss domain metadata. */
    private void commitAsOtherWriter(String deltaPath) {
        TableManager.loadSnapshot(deltaPath)
                .build(engine)
                .buildUpdateTableTransaction("other-engine", Operation.WRITE)
                .build(engine)
                .commit(engine, CloseableIterable.emptyIterable());
    }

    /**
     * Commits a new metaData action built from the latest one, the way Spark alters a table. Delta
     * Kernel can't change the schema of a table without column mapping.
     */
    private void commitMetadataChange(String deltaPath, Consumer<ObjectNode> change)
            throws IOException {
        long version = TableManager.loadSnapshot(deltaPath).build(engine).getVersion();
        Path logDir = Paths.get(deltaPath, "_delta_log");
        ObjectNode metadata = null;
        for (long v = version; v >= 0 && metadata == null; v--) {
            for (String line : Files.readAllLines(logDir.resolve(String.format("%020d.json", v)))) {
                JsonNode action = readTree(line);
                if (action.has("metaData")) {
                    metadata = (ObjectNode) action.get("metaData");
                }
            }
        }
        assertThat(metadata).isNotNull();
        change.accept(metadata);
        ObjectNode action = OBJECT_MAPPER.createObjectNode();
        action.set("metaData", metadata);
        Files.write(
                logDir.resolve(String.format("%020d.json", version + 1)),
                Collections.singletonList(action.toString()),
                StandardOpenOption.CREATE_NEW);
    }

    private void assertCreateFlussTableRejected(TablePath tablePath) {
        assertThatThrownBy(
                        () ->
                                new DeltaLakeCatalog(configuration)
                                        .createTable(
                                                tablePath,
                                                logTableDescriptor(false),
                                                creatingFlussTable()))
                .isInstanceOf(TableAlreadyExistException.class)
                .hasMessageContaining("not empty");
    }

    private DeltaWriteResult writeOneRow(TablePath tablePath, TableInfo tableInfo)
            throws IOException {
        try (LakeWriter<DeltaWriteResult> writer =
                createLakeWriter(tablePath, 0, null, tableInfo)) {
            writer.write(new GenericRecord(0, 0, ChangeType.APPEND_ONLY, genRow(0, null, 0)));
            return writer.complete();
        }
    }

    private static JsonNode readTree(String json) {
        try {
            return OBJECT_MAPPER.readTree(json);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private TableInfo createTable(TablePath tablePath, boolean isPartitioned) throws Exception {
        return createTable(tablePath, logTableDescriptor(isPartitioned));
    }

    private TableInfo createTable(TablePath tablePath, TableDescriptor descriptor)
            throws Exception {
        new DeltaLakeCatalog(configuration)
                .createTable(tablePath, descriptor, new TestingLakeCatalogContext());
        return TableInfo.of(tablePath, 0, 1, descriptor, DEFAULT_REMOTE_DATA_DIR, 1L, 1L);
    }

    private static GenericRow genRow(int bucket, @Nullable String partition, int i) {
        return GenericRow.of(
                i,
                BinaryString.fromString("bucket" + bucket + "_" + i),
                BinaryString.fromString(partition == null ? "bucket" + bucket : partition),
                new GenericArray(new Object[] {BinaryString.fromString("t" + i), null}),
                TimestampLtz.fromEpochMillis(i * 1000L));
    }

    private static String expectedRow(int bucket, @Nullable String partition, int i) {
        return String.format(
                "+I[%d, bucket%d_%d, %s, [t%d, null], %d]",
                i, bucket, i, partition == null ? "bucket" + bucket : partition, i, i * 1000_000L);
    }

    private LakeCommitter<DeltaWriteResult, DeltaCommittable> createLakeCommitter(
            TablePath tablePath, TableInfo tableInfo) throws IOException {
        return tieringFactory.createLakeCommitter(
                DeltaTestUtils.committerContext(tablePath, tableInfo));
    }

    private LakeWriter<DeltaWriteResult> createLakeWriter(
            TablePath tablePath, int bucket, @Nullable String partition, TableInfo tableInfo)
            throws IOException {
        return tieringFactory.createLakeWriter(
                DeltaTestUtils.writerContext(tablePath, bucket, partition, tableInfo));
    }
}
