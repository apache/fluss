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

import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.tiering.LakeFileChangeSplit;
import org.apache.fluss.client.tiering.PositionIndexDeltaBuilder;
import org.apache.fluss.client.tiering.TieringCommitterInitContext;
import org.apache.fluss.client.tiering.TieringSplit;
import org.apache.fluss.client.tiering.TieringSplitGenerator;
import org.apache.fluss.client.tiering.TieringWriterInitContext;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.flink.sink.testutils.TestAdminAdapter;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.committer.LakeCommitter.CommitContext;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.iceberg.IcebergLakeStorage;
import org.apache.fluss.lake.iceberg.IcebergSchemaUtils;
import org.apache.fluss.lake.iceberg.source.IcebergLakeSource;
import org.apache.fluss.lake.iceberg.source.IcebergSplit;
import org.apache.fluss.lake.iceberg.tiering.writer.DeletionVectorTaskWriter;
import org.apache.fluss.lake.iceberg.utils.IcebergPartitionSpecUtils;
import org.apache.fluss.lake.source.DataFileChanges;
import org.apache.fluss.lake.writer.DuplicatePrimaryKeyException;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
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
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;

import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.SstFileReader;
import io.github.fluss_contrib.rocksdb.SstFileReaderIterator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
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
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY;
import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.lake.writer.WriterInitContext.UNKNOWN_SPLIT_INDEX;
import static org.apache.fluss.lake.writer.WriterInitContext.UNKNOWN_TIERING_ROUND_TIMESTAMP;
import static org.apache.fluss.record.ChangeType.DELETE;
import static org.apache.fluss.record.ChangeType.INSERT;
import static org.apache.fluss.record.ChangeType.UPDATE_AFTER;
import static org.apache.fluss.record.ChangeType.UPDATE_BEFORE;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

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
    private IcebergLakeSource source;
    private IcebergLakeStorage lakeStorage;

    @AfterEach
    void tearDown() throws Exception {
        if (catalog instanceof AutoCloseable) {
            ((AutoCloseable) catalog).close();
        }
        assertThat(memory.used()).isZero();
        assertThat(spillDirectories()).isEmpty();
    }

    @Test
    void testCloseDuringCompaction() throws Exception {
        createTableWithSmallFiles(3);
        List<Path> existing = dataFiles();
        // Only the compaction buffer spills. The log writer adds a single row.
        memory = new WriterMemoryPool(256);
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.write(record(INSERT, 5, 0));
            waitUntil(
                    () -> spillDirectories().length == 1,
                    Duration.ofSeconds(15),
                    "Compaction did not start before complete().");
        }
        assertThat(dataFiles()).containsExactlyInAnyOrderElementsOf(existing);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testCompactionPositionsAcrossRollsAndSpills(int format) throws Exception {
        createTableWithCompaction(format);
        String first = fileName(appendAndCommit(IntStream.range(0, 1600).toArray()));
        String second = fileName(appendAndCommit(IntStream.range(1600, 3200).toArray()));
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes(first, LongStream.range(0, 400).iterator());
            writer.writePositionDeletes(second, LongStream.range(0, 400).iterator());
            for (int i = 0; i < 400; i++) {
                writer.write(record(DELETE, i, 0));
                writer.write(record(DELETE, 1600 + i, 0));
            }
            commit(writer.complete());
        }
        // Both base files now have 25% deletes. Force the rewrite and the log writer to roll.
        table.updateProperties().set(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, "1").commit();
        memory = new WriterMemoryPool(4096);
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes(first, positions(500, 501));
            writer.writePositionDeletes(second, positions(502));
            writer.write(record(UPDATE_AFTER, 500, 1));
            writer.write(record(DELETE, 501, 0));
            writer.write(record(DELETE, 2102, 0));
            for (int i = 3200; i < 4300; i++) {
                writer.write(record(INSERT, i, 1));
            }
            IcebergWriteResult result = writer.complete();
            assertThat(result.rewriteDataFileResult().addedDataFiles()).hasSizeGreaterThan(2);
            assertThat(result.getWriteResult().dataFiles()).hasSizeGreaterThan(1);
            commit(result);
            assertStagedPositions(result.stagedBucket(), 2 * 1200 + 1100 - 2, 501, 2102);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testCompactionPreservesBytesWhenRewritingParquetAsOrc(int format) throws Exception {
        createTable(
                format,
                false,
                tableBuilder(DataTypes.BYTES())
                        .property(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION, true));
        DataFile original;
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            for (int id = 0; id < 4; id++) {
                writer.write(record(INSERT, id, new byte[] {(byte) id}));
            }
            original = commit(writer.complete()).dataFiles()[0];
        }
        assertThat(original.format()).isEqualTo(FileFormat.PARQUET);
        // One committed delete out of four rows triggers a rewrite on the next write.
        deleteAndCommit(fileName(original), 0);
        table.updateProperties().set(TableProperties.DEFAULT_FILE_FORMAT, "orc").commit();

        IcebergWriteResult result = deleteAndCommit(fileName(original), 1);
        assertThat(result.rewriteDataFileResult().addedDataFiles())
                .extracting(DataFile::format)
                .containsExactly(FileFormat.ORC);
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
            assertThat(rows)
                    .extracting(
                            row -> row.getField("id"),
                            row -> ((ByteBuffer) row.getField("val")).get())
                    .containsExactlyInAnyOrder(tuple(2, (byte) 2), tuple(3, (byte) 3));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testCompactionSkipsCommittedAndPendingDeletes(int format) throws Exception {
        createTableWithCompaction(format);
        String original = fileName(appendAndCommit(0, 1, 2, 3, 4));
        deleteAndCommit(original, 1, 4);
        long base = table.currentSnapshot().snapshotId();
        long[] lineage = format == 3 ? lineageOf(0) : null;
        memory = new WriterMemoryPool(128);
        IcebergWriteResult result;
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes(original, positions(2));
            writer.writePositionDeletes(original, positions(3));
            writer.write(record(UPDATE_AFTER, 2, 250));
            writer.write(record(DELETE, 3, 0));
            // One index entry exceeds the space left after reserving half the pool for compaction.
            assertThat(memory.used()).isLessThanOrEqualTo(memory.capacity());
            result = writer.complete();
        }

        assertThat(result.rewriteDataFileResult()).isNotNull();
        assertThat(result.rewriteDataFileResult().snapshotId()).isEqualTo(base);
        assertThat(result.rewriteDataFileResult().addedDataFiles())
                .extracting(DataFile::recordCount)
                .containsExactly(1L);
        assertThat(result.stagedBucket().getRemovedFiles()).containsExactly(original);
        WriteResult committed = commit(result);
        assertThat(committed.deleteFiles()).isEmpty();
        assertThat(committed.rewrittenDeleteFiles()).hasSize(1);
        assertThat(table.currentSnapshot().parentId()).isEqualTo(base);
        assertRows("0:0", "2:250");
        if (format == 3) {
            assertThat(lineageOf(0)).isEqualTo(lineage);
        }

        StagedBucketDelta staged = result.stagedBucket();
        FilePos survivor = assertStagedPositions(staged, 2, 3).get(0);
        String compacted = staged.getFiles().get(survivor.getFileId());
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes(compacted, positions(survivor.getRowPosition()));
            writer.write(record(UPDATE_AFTER, 0, 42));
            commit(writer.complete());
            assertRows("0:42", "2:250");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testPositionDeletesForCompactedAndUnchangedFiles(int format) throws Exception {
        createTableWithCompaction(format);
        String compacted = fileName(appendAndCommit(0, 1, 2));
        DataFile unchanged = appendAndCommit(3, 4);
        deleteAndCommit(compacted, 0);

        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes(compacted, positions(1));
            writer.writePositionDeletes(fileName(unchanged), positions(0));
            writer.write(record(DELETE, 1, 0));
            writer.write(record(DELETE, 3, 0));
            WriteResult result = commit(writer.complete());
            assertThat(result.rewrittenDeleteFiles()).hasSize(1);
            assertThat(result.referencedDataFiles()).containsExactly(unchanged.location());
            assertRows("2:0", "4:0");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testCompactionTimeoutBeforeFirstGroup(int format) throws Exception {
        createTableWithCompaction(format);
        String file = fileName(appendAndCommit(0, 1, 2));
        deleteAndCommit(file, 0);

        DelayedCompactionExecutor executor = new DelayedCompactionExecutor();
        try (DeletionVectorTaskWriter writer =
                DeletionVectorTaskWriter.create(
                        table,
                        writerContext(table.currentSnapshot().snapshotId(), BUCKET, null),
                        executor)) {
            writer.writePositionDeletes(file, positions(1));
            writer.write(record(DELETE, 1, 0));
            IcebergWriteResult result = writer.complete();
            assertThat(result.rewriteDataFileResult()).isNull();
            assertThat(result.stagedBucket().getRemovedFiles()).isEmpty();
            assertThat(commit(result).referencedDataFiles())
                    .extracting(path -> new FsPath(path.toString()).getName())
                    .containsExactly(file);
            assertRows("2:0");
        }
        assertThat(executor.isTerminated()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRejectPositionDeletesAfterFirstRecord(boolean autoCompaction) throws Exception {
        createTable(
                2,
                false,
                tableBuilder(DataTypes.INT())
                        .property(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION, autoCompaction));
        String file = fileName(appendAndCommit(1));
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.write(record(UPDATE_AFTER, 1, 42));
            assertThatThrownBy(() -> writer.writePositionDeletes(file, positions(0)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("before the first log record");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testPositionDeletesWithoutLogRecords(int format) throws Exception {
        String first = createTableWithSmallFiles(format).get(0);
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes(first, positions(0));
            IcebergWriteResult result = writer.complete();
            assertThat(result.rewriteDataFileResult()).isNull();
            assertThat(result.stagedBucket().getSsts()).isEmpty();
            assertThat(result.stagedBucket().getFiles()).isEmpty();
            commit(result);
            assertRows("1:0", "2:0", "3:0", "4:0");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testMergeSmallFilesWithoutPositionDeletes(int format) throws Exception {
        List<String> originals = createTableWithSmallFiles(format);
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.write(record(INSERT, 5, 0));
            IcebergWriteResult result = writer.complete();
            assertThat(result.stagedBucket().getRemovedFiles())
                    .containsExactlyInAnyOrderElementsOf(originals);
            assertThat(result.rewriteDataFileResult().addedDataFiles())
                    .extracting(DataFile::recordCount)
                    .containsExactly(5L);
            commit(result);
            assertRows("0:0", "1:0", "2:0", "3:0", "4:0", "5:0");
            assertStagedPositions(result.stagedBucket(), 6);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testCompactSmallFilesIncludingAllRowsDeleted(int format) throws Exception {
        List<String> originals = createTableWithSmallFiles(format);
        // Keep the first five files separate while adding a sixth to the same size tier.
        table.updateProperties().set(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, "1").commit();
        originals.add(fileName(appendAndCommit(5)));
        table.updateProperties().remove(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES).commit();

        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            for (String file : originals) {
                writer.writePositionDeletes(file, positions(0));
            }
            for (int id = 0; id < originals.size(); id++) {
                writer.write(record(DELETE, id, 0));
            }
            IcebergWriteResult result = writer.complete();
            assertThat(result.stagedBucket().getRemovedFiles()).hasSize(5);
            assertThat(result.stagedBucket().getFiles()).isEmpty();
            assertThat(result.rewriteDataFileResult().addedDataFiles()).isEmpty();
            originals.removeAll(result.stagedBucket().getRemovedFiles());
            assertThat(commit(result).referencedDataFiles())
                    .extracting(path -> new FsPath(path.toString()).getName())
                    .containsExactlyElementsOf(originals);
            assertRows();
        }
    }

    @ParameterizedTest
    @CsvSource({"12, 4", "50, 4", "75, 0", "99, 0"})
    void testCompactMediumAndLargeFiles(int fileSizePercent, int expectedRewrites)
            throws Exception {
        createTableWithCompaction(2);
        DataFile first = appendAndCommit(0);
        for (int id = 1; id < 4; id++) {
            appendAndCommit(id);
        }

        // Scale the target to put four one-row files in the desired size tier.
        long targetSize = (long) Math.ceil(first.fileSizeInBytes() * 100.0 / fileSizePercent);
        table.updateProperties()
                .set(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, Long.toString(targetSize))
                .commit();
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.write(record(INSERT, 4, 0));
            IcebergWriteResult result = writer.complete();
            assertThat(result.stagedBucket().getRemovedFiles()).hasSize(expectedRewrites);
            commit(result);
            assertRows("0:0", "1:0", "2:0", "3:0", "4:0");
        }
    }

    @Test
    void testCompactionKeepsSharedDeleteFile() throws Exception {
        createTableWithCompaction(2);
        DataFile rewritten = appendAndCommit(0, 1, 2, 3);
        DataFile unchanged = appendAndCommit(4, 5, 6, 7, 8);

        // One shared position delete file removes 25% of the first file and 20% of the second.
        PositionDeleteWriter<Record> deletes =
                Parquet.writeDeletes(
                                table.io().newOutputFile(table.location() + "/data/shared.parquet"))
                        .withSpec(table.spec())
                        .withPartition(rewritten.partition())
                        .buildPositionWriter();
        try (PositionDeleteWriter<Record> output = deletes) {
            Stream.of(rewritten.location(), unchanged.location())
                    .sorted()
                    .forEach(path -> output.write(PositionDelete.<Record>create().set(path, 0)));
        }
        table.newRowDelta().addDeletes(deletes.toDeleteFile()).commit();

        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.write(record(INSERT, 9, 0));
            IcebergWriteResult result = writer.complete();
            assertThat(result.stagedBucket().getRemovedFiles())
                    .containsExactly(fileName(rewritten));
            commit(result);
            assertRows("1:0", "2:0", "3:0", "5:0", "6:0", "7:0", "8:0", "9:0");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testCompactOnlyAboveTwentyPercentDeleted(int format) throws Exception {
        createTableWithCompaction(format);
        String file = fileName(appendAndCommit(0, 1, 2, 3, 4));

        // Compaction counts only previously committed deletes.
        assertThat(deleteAndCommit(file, 0).rewriteDataFileResult()).isNull();
        assertThat(deleteAndCommit(file, 1).rewriteDataFileResult()).isNull();
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.write(record(INSERT, 5, 0));
            IcebergWriteResult result = writer.complete();
            assertThat(result.rewriteDataFileResult()).isNotNull();
            assertThat(commit(result).rewrittenDeleteFiles()).hasSize(1);
            assertRows("2:0", "3:0", "4:0", "5:0");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testFallBackToPositionDeletesOnRewriteFailure(int format) throws Exception {
        createTableWithCompaction(format);
        // Keep the files separate until both groups are ready for compaction.
        table.updateProperties().set(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, "1").commit();
        DataFile original = appendAndCommit(0, 1, 2, 3);
        DataFile unavailable = appendAndCommit(4);
        for (int id = 5; id < 9; id++) {
            appendAndCommit(id);
        }
        deleteAndCommit(fileName(original), 0);
        table.updateProperties().remove(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES).commit();

        // The file with 25% deletes is rewritten before the group of five small files fails.
        memory = new WriterMemoryPool(128);
        List<Path> existing = dataFiles();
        Path path = Paths.get(URI.create(unavailable.location()));
        Path backup = Files.move(path, dir.toPath().resolve("backup"));
        IcebergWriteResult result;
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes(fileName(original), positions(1));
            writer.write(record(UPDATE_AFTER, 1, 42));
            result = writer.complete();
        } finally {
            Files.move(backup, path);
        }

        assertThat(result.rewriteDataFileResult()).isNull();
        WriteResult files = commit(result);
        assertThat(files.referencedDataFiles()).containsExactly(original.location());
        String updated = fileName(files.dataFiles()[0]);
        assertThat(result.stagedBucket().getRemovedFiles()).isEmpty();
        assertThat(result.stagedBucket().getFiles().values()).containsExactly(updated);
        assertThat(dataFiles())
                .filteredOn(file -> !existing.contains(file))
                .extracting(file -> file.getFileName().toString())
                .filteredOn(name -> !name.startsWith("."))
                .containsExactlyInAnyOrder(
                        updated, new FsPath(files.deleteFiles()[0].location()).getName());
        assertRows("1:42", "2:0", "3:0", "4:0", "5:0", "6:0", "7:0", "8:0");
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testAbortOnCompactionDeleteCountMismatch(int format) throws Exception {
        createTableWithCompaction(format);
        String file = fileName(appendAndCommit(0, 1, 2));
        deleteAndCommit(file, 0);
        List<Path> existing = dataFiles();
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            // The base snapshot already deleted position 0, so no live row can match it.
            writer.writePositionDeletes(file, positions(0));
            writer.write(record(DELETE, 1, 0));
            writer.write(record(INSERT, 10, 1));
            assertThatThrownBy(writer::complete)
                    .rootCause()
                    .hasMessageContaining("expected 1, skipped 0");
        }
        assertThat(dataFiles()).containsExactlyInAnyOrderElementsOf(existing);
        assertRows("1:0", "2:0");
    }

    @Test
    void testMissingFileInBackgroundCompaction() throws Exception {
        createTableWithCompaction(3);
        appendAndCommit(1);
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes("missing.parquet", positions(0));
            writer.write(record(DELETE, 1, 0));
            assertThatThrownBy(writer::complete)
                    .isInstanceOf(TableNoLongerTierableException.class)
                    .hasMessageContaining("missing.parquet");
        }
    }

    @Test
    void testAbortCompletedRewriteOnIndexFailure() throws Exception {
        createTableWithSmallFiles(3);
        List<Path> existing = dataFiles();
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            // The rewrite keeps key 0, so the index merge rejects another live row for it.
            writer.write(record(INSERT, 0, 42));
            assertThatThrownBy(writer::complete).isInstanceOf(DuplicatePrimaryKeyException.class);
        }
        assertThat(dataFiles()).containsExactlyInAnyOrderElementsOf(existing);
        assertRows("0:0", "1:0", "2:0", "3:0", "4:0");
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
            writer.writePositionDeletes(name, positions(2, 1));
            writer.writePositionDeletes(name, positions(1));
            writer.write(record(UPDATE_BEFORE, 1, 0));
            writer.write(record(UPDATE_AFTER, 1, 1));
            writer.write(record(DELETE, 2, 0));
            WriteResult result = commit(writer.complete());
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
        }
        assertRows("0:0", "1:1", "3:0");

        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes(name, positions(0));
            writer.writePositionDeletes(fileName(updated), positions(0));
            writer.write(record(DELETE, 0, 0));
            writer.write(record(DELETE, 1, 1));
            WriteResult result = commit(writer.complete());
            assertThat(result.dataFiles()).isEmpty();
            assertThat(result.deleteFiles())
                    .extracting(DeleteFile::recordCount)
                    .containsExactlyInAnyOrder(3L, 1L);
            assertThat(result.referencedDataFiles())
                    .containsExactlyInAnyOrder(original.location(), updated.location());
            assertThat(result.rewrittenDeleteFiles())
                    .extracting(DeleteFile::location)
                    .containsExactly(first.location());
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
            writer.writePositionDeletes(file, positions(1));
            writer.write(record(UPDATE_AFTER, 2, 1));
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
        createPartitionedTable();
        TableBucket target = new TableBucket(1L, 10L, 2);
        DataFile original = singleDataFile(commit(writeRegion(target, "east")));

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
            WriteResult result = commit(writer.complete());
            assertThat(result.referencedDataFiles()).containsExactly(original.location());
        }
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
            assertThat(rows).isEmpty();
        }
    }

    @Test
    void testWritePositionIndexAcrossFiles() throws Exception {
        createTable(3);
        table.updateProperties().set(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, "1").commit();
        int rowCount = 1001;
        IcebergWriteResult result = writeRows(IntStream.range(0, rowCount).toArray());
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRejectUnsupportedLayout(boolean legacy) {
        createTable(legacy ? 3 : 1, legacy, tableBuilder(DataTypes.INT()));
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
            assertThatThrownBy(() -> writer.writePositionDeletes(original, positions(-1)))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Negative row position");
        }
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
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.write(record(INSERT, 1, 1));
        }
        assertThat(dataFiles()).isEmpty();
        assertThat(new File(dir, "rowPos")).doesNotExist();
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testAbortOnDuplicateKey(int format) throws Exception {
        createTable(format);
        String name = fileName(appendAndCommit(1, 0));
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes(name, positions(1));
            writer.write(record(DELETE, 0, 0));
            commit(writer.complete());
        }
        List<Path> existing = dataFiles();
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes(name, positions(0));
            writer.write(record(INSERT, 2, 0));
            writer.write(record(UPDATE_AFTER, 2, 1));
            assertThatThrownBy(writer::complete).isInstanceOf(DuplicatePrimaryKeyException.class);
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

    @Test
    void testPlanFileChangesAcrossRewrites() throws Exception {
        createTable(3);
        DataFile original = appendAndCommit(0, 1, 2);
        long base = table.currentSnapshot().snapshotId();
        DataFile intermediate = rewrite(original, 2, 1, 0);
        // Registration failed after moving the tag. Retry from the same base after it expires.
        try (LakeCommitter<?, ?> committer = newCommitter()) {
            committer.protectSnapshot(table.currentSnapshot().snapshotId());
        }
        table.refresh();
        rewrite(intermediate, 1, 2, 0);
        table.expireSnapshots().expireSnapshotId(base).commit();

        LakeFileChangeSplit split = planFileChanges(base, Collections.singletonMap(BUCKET, 3L));
        assertThat(split.getBaseLakeSnapshotId()).isEqualTo(base);
        assertThat(split.getTargetLakeSnapshotId()).isEqualTo(table.currentSnapshot().snapshotId());
        assertThat(split.getRemovedFileNames()).containsExactly(fileName(original));
        assertThat(split.getAddedFileSplits()).hasSize(1);

        memory = new WriterMemoryPool(64);
        StagedBucketDelta staged =
                PositionIndexDeltaBuilder.buildFromFileChanges(
                        writerContext(base, BUCKET, null),
                        lakeStorage,
                        split.getAddedFileSplits(),
                        split.getRemovedFileNames());
        assertThat(staged.getRemovedFiles()).containsExactly(fileName(original));
        assertStagedPositions(staged, 3);
    }

    @Test
    void testSkipRewritesOfDroppedPartitions() throws Exception {
        createPartitionedTable();
        TableBucket east = new TableBucket(1L, 10L, 2);
        TableBucket west = new TableBucket(1L, 11L, 2);
        DataFile dropped = singleDataFile(commit(writeRegion(east, "east")));
        DataFile live = singleDataFile(commit(writeRegion(west, "west")));
        long base = table.currentSnapshot().snapshotId();
        Map<TableBucket, Long> offsets = new HashMap<>();
        offsets.put(east, 1L);
        offsets.put(west, 1L);
        PartitionInfo remaining =
                new PartitionInfo(
                        11L, ResolvedPartitionSpec.fromPartitionValue("region", "west"), null, 4);

        rewriteRegion(dropped, east, "east");
        LakeFileChangeSplit empty = planFileChanges(base, offsets, remaining);
        assertThat(empty.isEmpty()).isTrue();
        assertThat(empty.getBaseLakeSnapshotId()).isEqualTo(base);
        assertThat(empty.getTargetLakeSnapshotId()).isEqualTo(table.currentSnapshot().snapshotId());

        rewriteRegion(live, west, "west");
        LakeFileChangeSplit split = planFileChanges(base, offsets, remaining);
        assertThat(split.getTableBucket()).isEqualTo(west);
        assertThat(split.getPartitionName()).isEqualTo("west");
        assertThat(split.getRemovedFileNames()).containsExactly(fileName(live));
        assertThat(split.getAddedFileSplits()).hasSize(1);
    }

    @Test
    void testRejectRewriteForRecreatedPartition() throws Exception {
        createPartitionedTable();
        TableBucket original = new TableBucket(1L, 10L, 2);
        DataFile oldFile = singleDataFile(commit(writeRegion(original, "east")));
        long base = table.currentSnapshot().snapshotId();
        rewriteRegion(oldFile, original, "east");

        PartitionInfo recreated =
                new PartitionInfo(
                        20L, ResolvedPartitionSpec.fromPartitionValue("region", "east"), null, 4);
        Map<TableBucket, Long> offsets = Collections.singletonMap(original, 1L);
        assertThatThrownBy(() -> planFileChanges(base, offsets, recreated))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("did not exist at snapshot");
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testChangedFileScanUsesTargetDeletesAndPhysicalPositions(int format) throws Exception {
        createTable(format);
        DataFile old = appendAndCommit(0, 1, 2);
        long base = table.currentSnapshot().snapshotId();
        DataFile replacement = rewrite(old, 0, 1, 2);
        long rewritten = table.currentSnapshot().snapshotId();
        deleteAndCommit(fileName(replacement), 1);
        long target = table.currentSnapshot().snapshotId();
        assertThat(source.getDataFileChanges(rewritten, target)).isNull();

        // Advance the table so the scan must use the requested snapshot.
        appendAndCommit(3);
        DataFileChanges<IcebergSplit> changes = source.getDataFileChanges(base, target);
        assertThat(changes.getSnapshotId()).isEqualTo(target);
        assertThat(changes.getRemovedFiles().get(null).get(0)).containsExactly(fileName(old));
        assertThat(changes.getAddedFileSplits()).hasSize(1);
        IcebergSplit split = changes.getAddedFileSplits().get(0);
        assertThat(split.fileNames()).containsExactly(fileName(replacement));
        assertThat(split.fileScanTask().deletes()).isNotEmpty();
        StagedBucketDelta part = indexFiles(base, changes);
        table.manageSnapshots().rollbackTo(target).commit();
        Map<Integer, FilePos> positions = assertStagedPositions(part, 2);
        assertThat(positions.get(2).getRowPosition()).isEqualTo(2);
        assertRows("0:0", "2:0");
    }

    @Test
    void testAppendAndRemovalOnly() throws Exception {
        createTable(2);
        appendAndCommit(1);
        long base = table.currentSnapshot().snapshotId();
        assertThat(source.getDataFileChanges(EMPTY_LAKE, null)).isNull();
        assertThat(source.getDataFileChanges(base, null)).isNull();

        DataFile file = appendAndCommit(2);
        long appended = table.currentSnapshot().snapshotId();
        assertThat(source.getDataFileChanges(base, appended)).isNull();
        assertThatThrownBy(() -> source.getDataFileChanges(appended, base))
                .isInstanceOf(TableNoLongerTierableException.class);

        table.newDelete().deleteFile(file).commit();
        DataFileChanges<IcebergSplit> changes = source.getDataFileChanges(appended, null);
        StagedBucketDelta delta = indexFiles(appended, changes);
        assertThat(delta.getRemovedFiles()).containsExactly(fileName(file));
        assertThat(delta.getFiles()).isEmpty();
        assertThat(delta.getSsts()).isEmpty();
        assertThat(source.getDataFileChanges(base, null)).isNull();
    }

    @ParameterizedTest
    @CsvSource({"east, 2, true", "east, 3, false", "west, 2, false"})
    void testRewriteChecksFileNamesWithinBucket(String region, String bucket, boolean ambiguous)
            throws Exception {
        createPartitionedTable();
        DataFiles.Builder files =
                DataFiles.builder(table.spec()).withRecordCount(1).withFileSizeInBytes(100);
        DataFile unchanged =
                files.withPath(table.location() + "/a/f.parquet")
                        .withPartitionValues(Arrays.asList("east", "2"))
                        .build();
        DataFile original =
                files.withPath(table.location() + "/original.parquet")
                        .withPartitionValues(Arrays.asList(region, bucket))
                        .build();
        table.newAppend().appendFile(unchanged).appendFile(original).commit();
        long base = table.currentSnapshot().snapshotId();

        DataFile replacement = files.withPath(table.location() + "/b/f.parquet").build();
        table.newRewrite().deleteFile(original).addFile(replacement).commit();

        if (ambiguous) {
            assertThatThrownBy(() -> source.getDataFileChanges(base, null))
                    .isInstanceOf(TableNoLongerTierableException.class)
                    .hasMessageContaining("Ambiguous data file f.parquet");
        } else {
            assertThat(source.getDataFileChanges(base, null).getAddedFileSplits())
                    .extracting(split -> split.fileScanTask().file().location())
                    .containsExactly(replacement.location());
        }
    }

    @Test
    void testRewriteTracksFullPaths() throws Exception {
        createTable(2);
        DataFile original = appendAndCommit(1);
        long base = table.currentSnapshot().snapshotId();
        String name = fileName(original);
        DataFile moved =
                DataFiles.builder(table.spec())
                        .copy(original)
                        .withPath(table.location() + "/moved/" + name)
                        .build();
        table.newRewrite().deleteFile(original).addFile(moved).commit();
        DataFileChanges<IcebergSplit> changes = source.getDataFileChanges(base, null);
        assertThat(changes.getRemovedFiles().get(null).get(0)).containsExactly(name);
        assertThat(changes.getAddedFileSplits())
                .extracting(split -> split.fileScanTask().file().location())
                .containsExactly(moved.location());

        table.newRewrite().deleteFile(moved).addFile(original).commit();
        assertThat(source.getDataFileChanges(base, null)).isNull();
    }

    @Test
    void testIndexPrimaryKeysAfterSchemaReorder() throws Exception {
        createTable(2);
        DataFile file = appendAndCommit(1, 2);
        long base = table.currentSnapshot().snapshotId();
        rewrite(file, 2, 1);
        DataFileChanges<IcebergSplit> changes = source.getDataFileChanges(base, null);
        table.updateSchema().moveFirst("val").commit();
        assertStagedPositions(indexFiles(base, changes), 2);
    }

    private LakeFileChangeSplit planFileChanges(
            long base, Map<TableBucket, Long> offsets, PartitionInfo... partitions)
            throws Exception {
        LakeSnapshot snapshot = new LakeSnapshot(base, offsets);
        TestAdminAdapter admin =
                new TestAdminAdapter() {
                    @Override
                    public CompletableFuture<List<PartitionInfo>> listPartitionInfos(
                            TablePath path, boolean includeSystemPartitions) {
                        return CompletableFuture.completedFuture(Arrays.asList(partitions));
                    }

                    @Override
                    public CompletableFuture<LakeSnapshot> getLatestLakeSnapshot(TablePath path) {
                        return CompletableFuture.completedFuture(snapshot);
                    }
                };
        try (LakeCommitter<?, ?> committer = newCommitter()) {
            List<TieringSplit> splits =
                    new TieringSplitGenerator(admin)
                            .generateSplitsForDeletionVectorTable(info, committer, lakeStorage);
            assertThat(splits).hasSize(1);
            return (LakeFileChangeSplit) splits.get(0);
        }
    }

    private StagedBucketDelta indexFiles(long base, DataFileChanges<IcebergSplit> changes)
            throws IOException {
        List<byte[]> tasks = new ArrayList<>();
        for (IcebergSplit split : changes.getAddedFileSplits()) {
            tasks.add(source.getSplitSerializer().serialize(split));
        }
        return PositionIndexDeltaBuilder.buildFromFileChanges(
                writerContext(base, BUCKET, null),
                lakeStorage,
                tasks,
                changes.getRemovedFiles().get(null).get(0));
    }

    private void createPartitionedTable() {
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
    }

    private IcebergWriteResult writeRegion(TableBucket bucket, String region) throws IOException {
        long base =
                table.currentSnapshot() == null ? EMPTY_LAKE : table.currentSnapshot().snapshotId();
        try (LakeWriter<IcebergWriteResult> writer = newWriter(base, bucket, region)) {
            // Iceberg's bucket(4, id) maps id 4 to bucket 2.
            writer.write(record(INSERT, 4, BinaryString.fromString(region)));
            return writer.complete();
        }
    }

    private void rewriteRegion(DataFile original, TableBucket bucket, String region)
            throws IOException {
        DataFile replacement = singleDataFile(writeRegion(bucket, region).getWriteResult());
        table.newRewrite().deleteFile(original).addFile(replacement).commit();
    }

    private void createTable(int version) {
        createTable(version, false, tableBuilder(DataTypes.INT()));
    }

    private void createTableWithCompaction(int version) {
        createTable(
                version,
                false,
                tableBuilder(DataTypes.INT())
                        .property(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION, true));
    }

    private List<String> createTableWithSmallFiles(int version) throws Exception {
        createTableWithCompaction(version);
        List<String> files = new ArrayList<>();
        for (int id = 0; id < 5; id++) {
            files.add(fileName(appendAndCommit(id)));
        }
        return files;
    }

    private static TableDescriptor.Builder tableBuilder(DataType valueType) {
        return TableDescriptor.builder()
                .schema(
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("val", valueType)
                                .primaryKey("id")
                                .build())
                .distributedBy(1);
    }

    private void createTable(int version, boolean legacy, TableDescriptor.Builder builder) {
        Configuration conf = new Configuration();
        conf.setString("warehouse", dir.toURI().toString());
        conf.setString("type", "hadoop");
        conf.setString("name", "test");
        catalog = new IcebergCatalogProvider(conf).get();
        ((SupportsNamespaces) catalog).createNamespace(Namespace.of("db"));
        factory = new IcebergLakeTieringFactory(conf);
        source = new IcebergLakeSource(conf, PATH);
        lakeStorage = new IcebergLakeStorage(conf);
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
        return factory.createLakeWriter(writerContext(baseSnapshotId, bucket, partition));
    }

    private TieringWriterInitContext writerContext(
            long baseSnapshotId, TableBucket bucket, @Nullable String partition) {
        return new TieringWriterInitContext(
                PATH,
                bucket,
                partition,
                info,
                UNKNOWN_SPLIT_INDEX,
                UNKNOWN_TIERING_ROUND_TIMESTAMP,
                info.getNumBuckets(),
                new String[] {dir.getPath()},
                baseSnapshotId,
                new FsPath(dir.toURI()),
                memory);
    }

    private IcebergWriteResult writeRows(int... ids) throws IOException {
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            for (int id : ids) {
                writer.write(record(INSERT, id, 0));
            }
            return writer.complete();
        }
    }

    private DataFile appendAndCommit(int... ids) throws Exception {
        return singleDataFile(commit(writeRows(ids)));
    }

    private DataFile rewrite(DataFile original, int... ids) throws IOException {
        DataFile replacement = singleDataFile(writeRows(ids).getWriteResult());
        table.newRewrite().deleteFile(original).addFile(replacement).commit();
        return replacement;
    }

    private static DataFile singleDataFile(WriteResult result) {
        assertThat(result.deleteFiles()).isEmpty();
        assertThat(result.dataFiles()).hasSize(1);
        return result.dataFiles()[0];
    }

    // The input files for these deletes use the row position as the primary key.
    private IcebergWriteResult deleteAndCommit(String file, int... ids) throws Exception {
        try (LakeWriter<IcebergWriteResult> writer = newWriter()) {
            writer.writePositionDeletes(file, IntStream.of(ids).asLongStream().iterator());
            for (int id : ids) {
                writer.write(record(DELETE, id, null));
            }
            IcebergWriteResult result = writer.complete();
            commit(result);
            return result;
        }
    }

    private static String fileName(DataFile file) {
        return new FsPath(file.location()).getName();
    }

    private static PrimitiveIterator.OfLong positions(long... positions) {
        return LongStream.of(positions).iterator();
    }

    private GenericRecord record(ChangeType kind, int id, Object value) {
        return new GenericRecord(nextOffset++, 0L, kind, GenericRow.of(id, value));
    }

    private LakeCommitter<IcebergWriteResult, IcebergCommittable> newCommitter()
            throws IOException {
        return factory.createLakeCommitter(
                new TieringCommitterInitContext(
                        PATH, info, new Configuration(), new Configuration()));
    }

    private WriteResult commit(IcebergWriteResult written) throws Exception {
        IcebergWriteResultSerializer serializer = new IcebergWriteResultSerializer();
        IcebergWriteResult result =
                serializer.deserialize(serializer.getVersion(), serializer.serialize(written));
        StagedBucketDelta staged = result.stagedBucket();
        assertThat(staged).usingRecursiveComparison().isEqualTo(written.stagedBucket());

        CommitContext context =
                new CommitContext(
                        Collections.singletonMap(
                                FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY,
                                "manifest-" + staged.getStageId()),
                        Collections.emptyMap(),
                        staged.getBaseSnapshotId());
        try (LakeCommitter<IcebergWriteResult, IcebergCommittable> committer = newCommitter()) {
            committer.commit(committer.toCommittable(Collections.singletonList(result)), context);
        }
        table.refresh();
        return result.getWriteResult();
    }

    private List<Path> dataFiles() throws IOException {
        try (Stream<Path> paths = Files.walk(dir.toPath().resolve("db/orders/data"))) {
            return paths.filter(Files::isRegularFile).collect(Collectors.toList());
        }
    }

    private File[] spillDirectories() {
        return dir.listFiles(file -> file.getName().startsWith("fluss-iceberg-index-"));
    }

    private long[] lineageOf(int key) throws IOException {
        org.apache.iceberg.Schema projection = MetadataColumns.schemaWithRowLineage(table.schema());
        try (CloseableIterable<Record> rows =
                IcebergGenerics.read(table).project(projection).build()) {
            for (Record row : rows) {
                if ((int) row.getField("id") == key) {
                    return new long[] {
                        (long) row.getField(MetadataColumns.ROW_ID.name()),
                        (long) row.getField(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name())
                    };
                }
            }
        }
        throw new AssertionError("Missing row for key " + key);
    }

    private Map<Integer, FilePos> assertStagedPositions(
            StagedBucketDelta staged, int rowCount, int... deletedKeys)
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
                for (int deletedKey : deletedKeys) {
                    assertThat(indexEntry(iterator, encoder, deletedKey)).isEmpty();
                }
                Map<Integer, FilePos> positions = new HashMap<>();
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
                    assertThat(positions.put(id, pos)).isNull();
                }
                assertThat(positions).hasSize(rowCount);
                return positions;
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

    /** Simulates the wait timing out before the compaction thread starts. */
    private static class DelayedCompactionExecutor
            extends ManuallyTriggeredScheduledExecutorService {
        @Override
        public <T> Future<T> submit(Callable<T> task) {
            return new FutureTask<T>(task) {
                @Override
                public T get(long timeout, TimeUnit unit) throws TimeoutException {
                    assertThat(unit.toSeconds(timeout)).isEqualTo(10);
                    throw new TimeoutException();
                }

                @Override
                public T get() throws InterruptedException, ExecutionException {
                    run();
                    return super.get();
                }
            };
        }
    }
}
