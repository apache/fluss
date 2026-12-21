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

package org.apache.fluss.lake.iceberg.tiering;

import org.apache.fluss.client.tiering.TieringCommitterInitContext;
import org.apache.fluss.client.tiering.TieringWriterInitContext;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.committer.LakeCommitter.CommitContext;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.iceberg.IcebergSchemaUtils;
import org.apache.fluss.lake.iceberg.utils.IcebergPartitionSpecUtils;
import org.apache.fluss.lake.writer.DuplicatePrimaryKeyException;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.GenericRecord;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.types.DataTypes;

import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.SstFileReader;
import io.github.fluss_contrib.rocksdb.SstFileReaderIterator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.WriteResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.PrimitiveIterator;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_DV_MANIFEST_PROPERTY;
import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.lake.writer.WriterInitContext.UNKNOWN_SPLIT_INDEX;
import static org.apache.fluss.lake.writer.WriterInitContext.UNKNOWN_TIERING_ROUND_TIMESTAMP;
import static org.apache.fluss.record.ChangeType.DELETE;
import static org.apache.fluss.record.ChangeType.INSERT;
import static org.apache.fluss.record.ChangeType.UPDATE_AFTER;
import static org.apache.fluss.record.ChangeType.UPDATE_BEFORE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises deletion vector writes and commits against real Iceberg files. */
class IcebergDeletionVectorWriterTest {
    private static final TablePath PATH = TablePath.of("db", "orders");
    private static final TableBucket BUCKET = new TableBucket(1L, 0);

    @TempDir private File dir;
    private WriterMemoryPool memory = new WriterMemoryPool(1 << 20);
    private long nextOffset;
    private Catalog catalog;
    private Table table;
    private TableInfo info;
    private IcebergLakeTieringFactory factory;

    @AfterEach
    void tearDown() throws Exception {
        if (catalog instanceof AutoCloseable) {
            ((AutoCloseable) catalog).close();
        }
        assertThat(memory.used()).isZero();
        assertThat(spillDirectories()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testWriteAndMergePositionDeletes(int format) throws Exception {
        createTable(format);
        DataFile original = appendAndCommit(0, 1, 2, 3);
        String name = fileName(original);

        DataFile updated;
        DeleteFile first;
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.write(record(UPDATE_BEFORE, 1, 0));
            writer.write(record(UPDATE_AFTER, 1, 1));
            writer.write(record(DELETE, 2, 0));
            writer.writePositionDeletes(name, positions(2, 1));
            writer.writePositionDeletes(name, positions(1));
            IcebergWriteResult restored = roundTrip(writer.complete());
            WriteResult result = restored.getWriteResult();
            assertThat(result.dataFiles()).hasSize(1);
            updated = result.dataFiles()[0];
            assertThat(updated.recordCount()).isOne();
            assertThat(result.deleteFiles()).hasSize(1);
            first = result.deleteFiles()[0];
            assertThat(first.content()).isEqualTo(FileContent.POSITION_DELETES);
            assertThat(first.format())
                    .isEqualTo(format == 3 ? FileFormat.PUFFIN : FileFormat.PARQUET);
            assertThat(first.recordCount()).isEqualTo(2);
            assertThat(result.referencedDataFiles()).containsExactly(original.location());
            commit(restored);
        }
        assertRows("0:0", "1:1", "3:0");

        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.write(record(DELETE, 0, 0));
            writer.write(record(DELETE, 1, 1));
            writer.writePositionDeletes(name, positions(0));
            writer.writePositionDeletes(fileName(updated), positions(0));
            IcebergWriteResult restored = roundTrip(writer.complete());
            WriteResult result = restored.getWriteResult();
            assertThat(result.dataFiles()).isEmpty();
            assertThat(result.deleteFiles())
                    .extracting(DeleteFile::recordCount)
                    .containsExactlyInAnyOrder(3L, 1L);
            assertThat(result.referencedDataFiles())
                    .containsExactlyInAnyOrder(original.location(), updated.location());
            assertThat(result.rewrittenDeleteFiles())
                    .extracting(DeleteFile::location)
                    .containsExactly(first.location());
            commit(restored);
        }
        assertThat(table.snapshots()).hasSize(3);
        assertThat(table.currentSnapshot().removedDeleteFiles(table.io()))
                .extracting(DeleteFile::location)
                .containsExactly(first.location());
        assertRows("3:0");
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testAbortKeepsThePreviousDeleteFile(int format) throws Exception {
        createTable(format);
        String file = fileName(appendAndCommit(1, 2));
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes(file, positions(0));
            commit(writer.complete());
        }
        List<Path> original = dataFiles();
        try (LakeWriter<IcebergWriteResult> writer = newWriter();
                LakeCommitter<IcebergWriteResult, IcebergCommittable> committer = newCommitter()) {
            writer.write(record(UPDATE_AFTER, 2, 1));
            writer.writePositionDeletes(file, positions(1));
            IcebergCommittable files =
                    committer.toCommittable(Collections.singletonList(writer.complete()));
            assertThat(files.getRewrittenDeleteFiles()).hasSize(1);
            committer.abort(files);
        }
        assertThat(dataFiles()).containsExactlyInAnyOrderElementsOf(original);
        assertRows("2:0");
    }

    @Test
    void testPositionDeletesAreScopedToPartitionAndBucket() throws Exception {
        createTable(
                3,
                false,
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("region", DataTypes.STRING())
                                        .primaryKey("id", "region")
                                        .build())
                        .partitionedBy("region")
                        .distributedBy(4, "id"));
        TableBucket target = new TableBucket(1L, 10L, 2);
        DataFile original;
        try (LakeWriter<IcebergWriteResult> writer = newWriter(EMPTY_LAKE, target, "east")) {
            // Iceberg's bucket(4, id) maps id 4 to bucket 2.
            GenericRow row = GenericRow.of(4, BinaryString.fromString("east"));
            writer.write(new GenericRecord(nextOffset++, 0L, INSERT, row));
            IcebergWriteResult result = writer.complete();
            original = result.getWriteResult().dataFiles()[0];
            commit(result);
        }

        long base = table.currentSnapshot().snapshotId();
        String name = fileName(original);
        try (LakeWriter<IcebergWriteResult> otherPartition =
                        newWriter(base, new TableBucket(1L, 11L, 2), "west");
                LakeWriter<IcebergWriteResult> otherBucket =
                        newWriter(base, new TableBucket(1L, 10L, 0), "east")) {
            assertInvalidPosition(otherPartition, name, 0, "missing from snapshot");
            assertInvalidPosition(otherBucket, name, 0, "missing from snapshot");
        }
        try (LakeWriter<IcebergWriteResult> writer = newWriter(base, target, "east")) {
            writer.writePositionDeletes(name, positions(0));
            IcebergWriteResult restored = roundTrip(writer.complete());
            WriteResult result = restored.getWriteResult();
            assertThat(result.referencedDataFiles()).containsExactly(original.location());
            commit(restored);
        }
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
            assertThat(rows).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testWritePositionIndexAcrossFiles(boolean spill) throws Exception {
        createTable(3);
        table.updateProperties().set(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, "1").commit();
        if (spill) {
            memory = new WriterMemoryPool(2048);
        }
        int rowCount = 1001;
        IcebergWriteResult result;
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.write(record(DELETE, 0, 0));
            writer.write(record(DELETE, -1, 0));
            writer.write(record(DELETE, -1, 0));
            for (int i = 0; i < rowCount; i++) {
                writer.write(record(INSERT, rowCount - 1 - i, i));
                assertThat(memory.used()).isLessThanOrEqualTo(memory.capacity());
            }
            assertThat(spillDirectories()).hasSize(spill ? 1 : 0);
            result = writer.complete();
            assertThat(memory.used()).isZero();
        }
        DataFile[] files = result.getWriteResult().dataFiles();
        assertThat(files).hasSizeGreaterThan(1);
        StagedBucketDelta staged = result.stagedBucket();
        assertThat(staged.getBucket()).isEqualTo(BUCKET);
        assertThat(staged.getBaseSnapshotId()).isEqualTo(EMPTY_LAKE);
        assertThat(staged.getSsts()).hasSize(1);
        assertThat(staged.getFiles()).hasSize(files.length);
        commit(result);
        assertStagedPositions(staged, rowCount);
    }

    @Test
    void testSpillWhenWritersShareMemory() throws Exception {
        createTable(3);
        memory = new WriterMemoryPool(128);
        try (LakeWriter<IcebergWriteResult> first = newWriter();
                LakeWriter<IcebergWriteResult> second = newWriter()) {
            first.write(record(INSERT, 0, 0));
            long oneEntry = memory.used();
            assertThat(oneEntry).isPositive();
            second.write(record(INSERT, 1, 1));
            assertThat(spillDirectories()).hasSize(1);
            assertThat(memory.used()).isEqualTo(oneEntry);
            assertThat(first.complete().stagedBucket().getSsts()).hasSize(1);
            assertThat(memory.used()).isEqualTo(oneEntry);
            assertThat(second.complete().stagedBucket().getSsts()).hasSize(1);
            assertThat(memory.used()).isZero();
        }
    }

    @Test
    void testEmptyPositionIndex() throws Exception {
        createTable(3);
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            StagedBucketDelta staged = writer.complete().stagedBucket();
            assertThat(staged.getSsts()).isEmpty();
            assertThat(staged.getFiles()).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRejectUnsupportedLayout(boolean legacy) {
        createTable(legacy ? 3 : 1, legacy);
        assertThatThrownBy(this::newWriter)
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Deletion vectors require");
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testRejectPositionsOutsideBaseSnapshot(int format) throws Exception {
        createTable(format);
        String original = fileName(appendAndCommit(1));
        long base = table.currentSnapshot().snapshotId();
        String later = fileName(appendAndCommit(2));

        try (LakeWriter<IcebergWriteResult> writer = newWriter(base)) {
            assertInvalidPosition(writer, original, 1, "Invalid position 1");
        }
        try (LakeWriter<IcebergWriteResult> writer = newWriter(base)) {
            assertInvalidPosition(writer, later, 0, "missing from snapshot");
        }
        assertRows("1:0", "2:0");
    }

    @Test
    void testCloseWithoutComplete() throws Exception {
        createTable(3);
        memory = new WriterMemoryPool(128);
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.write(record(INSERT, 1, 1));
            writer.write(record(INSERT, 2, 2));
            assertThat(memory.used()).isPositive();
            assertThatThrownBy(() -> writer.writePositionDeletes("file", positions(-1)))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Negative row position");
        }
        assertThat(new File(dir, "rowPos")).doesNotExist();
    }

    @ParameterizedTest
    @CsvSource({"2, UPDATE_AFTER, 100", "3, UPDATE_AFTER, 100", "3, DELETE, 1"})
    void testAbortOnDuplicateKey(int format, ChangeType change, int rows) throws Exception {
        createTable(format);
        String name = fileName(appendAndCommit(1, 0));
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.write(record(DELETE, 0, 0));
            writer.writePositionDeletes(name, positions(1));
            commit(writer.complete());
        }
        // Two entries fit in memory. A hundred rows force a multi-pass merge.
        memory = new WriterMemoryPool(256);
        List<Path> existing = dataFiles();
        long firstOffset = nextOffset;
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            for (int i = 0; i < rows; i++) {
                writer.write(record(INSERT, 2 + i, 0));
            }
            writer.write(record(change, 2, 1));
            writer.writePositionDeletes(name, positions(0));
            assertThatThrownBy(writer::complete)
                    .isInstanceOf(DuplicatePrimaryKeyException.class)
                    .hasMessage(
                            "Duplicate live key at offsets %d and %d",
                            firstOffset, firstOffset + rows);
        }
        assertThat(dataFiles()).containsExactlyInAnyOrderElementsOf(existing);
        assertRows("1:0");
    }

    private static void assertInvalidPosition(
            LakeWriter<IcebergWriteResult> writer, String file, long position, String reason) {
        assertThatThrownBy(
                        () -> {
                            writer.writePositionDeletes(file, positions(position));
                            writer.complete();
                        })
                .isInstanceOf(TableNoLongerTierableException.class)
                .hasMessageContaining(file)
                .hasMessageContaining(reason);
    }

    private void createTable(int version) {
        createTable(version, false);
    }

    private void createTable(int version, boolean legacy) {
        createTable(
                version,
                legacy,
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("val", DataTypes.INT())
                                        .primaryKey("id")
                                        .build())
                        .distributedBy(1));
    }

    private void createTable(int version, boolean legacy, TableDescriptor.Builder builder) {
        Configuration conf = new Configuration();
        conf.setString("warehouse", dir.toURI().toString());
        conf.setString("type", "hadoop");
        conf.setString("name", "test");
        catalog = new IcebergCatalogProvider(conf).get();
        ((SupportsNamespaces) catalog).createNamespace(Namespace.of("db"));
        factory = new IcebergLakeTieringFactory(conf);
        TableDescriptor descriptor =
                builder.property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .build();
        info = TableInfo.of(PATH, 1, 1, descriptor, dir.toURI().toString(), 1L, 1L);
        org.apache.iceberg.Schema schema =
                legacy
                        ? IcebergSchemaUtils.createLegacyIcebergSchema(descriptor, true)
                        : IcebergSchemaUtils.createIcebergSchema(descriptor, true);
        table =
                catalog.createTable(
                        toIceberg(PATH),
                        schema,
                        IcebergPartitionSpecUtils.createPartitionSpec(descriptor, schema),
                        Collections.singletonMap(
                                TableProperties.FORMAT_VERSION, String.valueOf(version)));
    }

    private LakeWriter<IcebergWriteResult> newWriter() throws IOException {
        return newWriter(
                table.currentSnapshot() == null
                        ? EMPTY_LAKE
                        : table.currentSnapshot().snapshotId());
    }

    private LakeWriter<IcebergWriteResult> newWriter(long baseSnapshotId) throws IOException {
        return newWriter(baseSnapshotId, BUCKET, null);
    }

    private LakeWriter<IcebergWriteResult> newWriter(
            long baseSnapshotId, TableBucket bucket, @Nullable String partition)
            throws IOException {
        return factory.createLakeWriter(
                new TieringWriterInitContext(
                        PATH,
                        bucket,
                        partition,
                        info,
                        UNKNOWN_SPLIT_INDEX,
                        UNKNOWN_TIERING_ROUND_TIMESTAMP,
                        info.getNumBuckets(),
                        new String[] {dir.getPath()}) {
                    @Override
                    public long baseSnapshotId() {
                        return baseSnapshotId;
                    }

                    @Override
                    public FsPath positionIndexDir() {
                        return new FsPath(dir.toURI());
                    }

                    @Override
                    public WriterMemoryPool writerMemoryPool() {
                        return memory;
                    }
                });
    }

    private DataFile appendAndCommit(int... ids) throws Exception {
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            for (int id : ids) {
                writer.write(record(INSERT, id, 0));
            }
            IcebergWriteResult result = writer.complete();
            assertThat(result.getWriteResult().deleteFiles()).isEmpty();
            assertThat(result.getWriteResult().dataFiles()).hasSize(1);
            commit(result);
            return result.getWriteResult().dataFiles()[0];
        }
    }

    private static String fileName(DataFile file) {
        return new FsPath(file.location()).getName();
    }

    private static PrimitiveIterator.OfLong positions(long... positions) {
        return LongStream.of(positions).iterator();
    }

    private GenericRecord record(ChangeType kind, int id, int value) {
        return new GenericRecord(nextOffset++, 0L, kind, GenericRow.of(id, value));
    }

    private static IcebergWriteResult roundTrip(IcebergWriteResult result) throws IOException {
        IcebergWriteResultSerializer serializer = new IcebergWriteResultSerializer();
        IcebergWriteResult restored =
                serializer.deserialize(serializer.getVersion(), serializer.serialize(result));
        assertThat(restored.stagedBucket())
                .usingRecursiveComparison()
                .isEqualTo(result.stagedBucket());
        return restored;
    }

    private LakeCommitter<IcebergWriteResult, IcebergCommittable> newCommitter()
            throws IOException {
        return factory.createLakeCommitter(
                new TieringCommitterInitContext(
                        PATH, info, new Configuration(), new Configuration()));
    }

    private void commit(IcebergWriteResult result) throws Exception {
        StagedBucketDelta staged = result.stagedBucket();
        CommitContext context =
                new CommitContext(
                        Collections.singletonMap(
                                FLUSS_LAKE_SNAP_DV_MANIFEST_PROPERTY,
                                "manifest-" + staged.getStageId()),
                        Collections.emptyMap(),
                        staged.getBaseSnapshotId());
        try (LakeCommitter<IcebergWriteResult, IcebergCommittable> committer = newCommitter()) {
            committer.commit(committer.toCommittable(Collections.singletonList(result)), context);
        }
        table.refresh();
    }

    private List<Path> dataFiles() throws IOException {
        try (Stream<Path> paths = Files.walk(dir.toPath().resolve("db/orders/data"))) {
            return paths.filter(Files::isRegularFile).collect(Collectors.toList());
        }
    }

    private File[] spillDirectories() {
        return dir.listFiles(file -> file.getName().startsWith("fluss-iceberg-index-"));
    }

    private void assertStagedPositions(StagedBucketDelta staged, int rowCount)
            throws RocksDBException, IOException {
        File stageDir = new File(dir, "rowPos/staging/" + staged.getStageId());
        File sst = new File(stageDir, staged.getSsts().get(0).getFileName());
        KeyEncoder encoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        info.getRowType(),
                        info.getPhysicalPrimaryKeys(),
                        info.getTableConfig(),
                        info.isDefaultBucketKey());
        // Read the actual positions so the test does not assume when Iceberg rolls a file.
        org.apache.iceberg.Schema projection =
                new org.apache.iceberg.Schema(
                        table.schema().findField("id"),
                        MetadataColumns.FILE_PATH,
                        MetadataColumns.ROW_POSITION);
        try (Options options = new Options();
                SstFileReader reader = new SstFileReader(options);
                ReadOptions readOptions = new ReadOptions();
                CloseableIterable<Record> rows =
                        IcebergGenerics.read(table).project(projection).build()) {
            reader.open(sst.toString());
            try (SstFileReaderIterator iterator = reader.newIterator(readOptions)) {
                assertThat(indexEntry(iterator, encoder, -1)).isEmpty();
                int checked = 0;
                for (Record row : rows) {
                    int id = (int) row.getField("id");
                    FilePos pos = FilePos.decode(indexEntry(iterator, encoder, id));
                    String path = row.getField(MetadataColumns.FILE_PATH.name()).toString();
                    assertThat(staged.getFiles())
                            .as("file for id %s", id)
                            .containsEntry(pos.getFileId(), new FsPath(path).getName());
                    assertThat(pos.getRowPosition())
                            .as("position for id %s", id)
                            .isEqualTo((long) row.getField(MetadataColumns.ROW_POSITION.name()));
                    checked++;
                }
                assertThat(checked).isEqualTo(rowCount);
            }
        }
    }

    private static byte[] indexEntry(SstFileReaderIterator iterator, KeyEncoder encoder, int id) {
        byte[] key = encoder.encodeKey(GenericRow.of(id, 0));
        iterator.seek(key);
        assertThat(iterator.isValid()).as("index entry for id %s", id).isTrue();
        assertThat(iterator.key()).isEqualTo(key);
        return iterator.value();
    }

    private void assertRows(String... expected) throws IOException {
        List<String> actual = new ArrayList<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
            for (Record row : rows) {
                actual.add(row.getField("id") + ":" + row.getField("val"));
            }
        }
        assertThat(actual).containsExactlyInAnyOrder(expected);
    }
}
