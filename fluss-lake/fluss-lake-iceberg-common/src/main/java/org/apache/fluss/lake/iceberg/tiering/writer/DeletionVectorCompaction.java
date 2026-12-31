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

package org.apache.fluss.lake.iceberg.tiering.writer;

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexBuffer;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;
import org.apache.fluss.lake.iceberg.source.IcebergRecordAsFlussRow;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.shaded.guava32.com.google.common.base.Throwables;
import org.apache.fluss.shaded.guava32.com.google.common.util.concurrent.Uninterruptibles;
import org.apache.fluss.utils.IOUtils;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.IcebergGenericReader;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.DeleteCounter;
import org.apache.iceberg.deletes.Deletes;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.DataFileSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static org.apache.iceberg.actions.SizeBasedFileRewritePlanner.MIN_FILE_SIZE_DEFAULT_RATIO;
import static org.apache.iceberg.actions.SizeBasedFileRewritePlanner.MIN_INPUT_FILES_DEFAULT;

/** Rewrites one bucket while the tiering thread writes its log records. */
final class DeletionVectorCompaction {
    private static final Logger LOG = LoggerFactory.getLogger(DeletionVectorCompaction.class);

    // Once complete() has waited this long, skip new groups but let the current group finish.
    private static final long COMPACTION_WAIT_SECONDS = 10;

    // Sentinel for rows read from Iceberg that carry no Fluss log offset.
    private static final long BEFORE_ALL_LOG_OFFSETS = Long.MIN_VALUE;

    private final Table table;
    private final WriterInitContext context;
    private final Map<String, PositionDeleteIndex> positionDeletes;
    private final KeyEncoder encoder;
    private final PositionIndexBuffer indexBuffer;
    private final DataFileSet removed = DataFileSet.create();
    private final DataFileSet added = DataFileSet.create();
    private final List<FileScanTask> filesForPositionDeletes = new ArrayList<>();
    private final List<DeleteFile> rewrittenDeleteFiles = new ArrayList<>();

    private Future<RewriteDataFileResult> rewriteTask;

    // Time spent loading files, planning groups and rewriting data on the compaction thread.
    private long compactionDurationMillis;

    // Set by the writer on timeout. The compaction thread checks it during planning and
    // between groups.
    private volatile boolean skipRemainingGroups;
    private volatile boolean cancelled;

    DeletionVectorCompaction(
            Table table,
            WriterInitContext context,
            Map<String, PositionDeleteIndex> positionDeletes,
            KeyEncoder encoder,
            PositionIndexBuffer indexBuffer) {
        this.table = table;
        this.context = context;
        this.positionDeletes = positionDeletes;
        this.encoder = encoder;
        this.indexBuffer = indexBuffer;
    }

    void start(ExecutorService executor, Callable<Map<String, FileScanTask>> loadFiles) {
        rewriteTask =
                executor.submit(
                        () -> {
                            long startNanos = System.nanoTime();
                            RewriteDataFileResult result = compact(loadFiles.call());
                            compactionDurationMillis =
                                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                            return result;
                        });
    }

    @Nullable
    RewriteDataFileResult finish() throws IOException {
        long waitStartNanos = System.nanoTime();
        RewriteDataFileResult result = waitForCompaction();
        if (result != null || skipRemainingGroups) {
            LOG.info(
                    "Iceberg compaction for {} at snapshot {} took {} ms (tiering waited {} ms, input files={}, output files={}).",
                    context.tableBucket(),
                    context.baseSnapshotId(),
                    compactionDurationMillis,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - waitStartNanos),
                    removed.size(),
                    added.size());
            if (result != null && LOG.isDebugEnabled()) {
                LOG.debug(
                        "Iceberg compaction for {} rewrote {} into {}.",
                        context.tableBucket(),
                        fileLocations(removed),
                        fileLocations(added));
            }
        }
        return result;
    }

    PositionIndexBuffer indexBuffer() {
        return indexBuffer;
    }

    List<FileScanTask> filesForPositionDeletes() {
        return filesForPositionDeletes;
    }

    List<DeleteFile> rewrittenDeleteFiles() {
        return rewrittenDeleteFiles;
    }

    void abort() {
        // Future.cancel() can return before the writer has closed its files.
        cancelled = true;
        try {
            Uninterruptibles.getUninterruptibly(rewriteTask);
        } catch (ExecutionException ignored) {
            // finish() reports rewrite failures. We only need to wait for cleanup here.
        }
        discardRewrite();
    }

    @Nullable
    private RewriteDataFileResult waitForCompaction() throws IOException {
        try {
            try {
                return rewriteTask.get(COMPACTION_WAIT_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                // Finish the current group because some of its rows may already be in the index.
                // Files in later groups still get their position deletes.
                skipRemainingGroups = true;
                LOG.info(
                        "Still waiting for Iceberg compaction of {} after {} s. Skipping remaining file groups.",
                        context.tableBucket(),
                        COMPACTION_WAIT_SECONDS);
                return rewriteTask.get();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for Iceberg compaction.", e);
        } catch (ExecutionException e) {
            Throwables.throwIfUnchecked(e.getCause());
            throw new IOException("Failed to compact Iceberg data files.", e.getCause());
        }
    }

    private void discardRewrite() {
        CatalogUtil.deleteFiles(table.io(), fileLocations(added), "data file", true);
        added.clear();
        removed.clear();
        rewrittenDeleteFiles.clear();
    }

    @Nullable
    private RewriteDataFileResult compact(Map<String, FileScanTask> files) {
        try {
            for (List<FileScanTask> group : planCompaction(files.values())) {
                if (cancelled) {
                    throw new CancellationException();
                }
                if (skipRemainingGroups) {
                    break;
                }
                rewrite(group);
            }
        } catch (ValidationException | CancellationException e) {
            throw e;
        } catch (Exception e) {
            LOG.warn(
                    "Failed to compact bucket {}. Writing position deletes against the original files.",
                    context.tableBucket(),
                    e);
            discardRewrite();
        }
        for (String name : positionDeletes.keySet()) {
            FileScanTask task = files.get(name);
            if (!removed.contains(task.file())) {
                filesForPositionDeletes.add(task);
            }
        }
        return removed.isEmpty()
                ? null
                : new RewriteDataFileResult(context.baseSnapshotId(), removed, added);
    }

    private List<List<FileScanTask>> planCompaction(Collection<FileScanTask> files) {
        long compactionTargetSizeInBytes = TaskWriterFactory.compactionTargetSize(table);
        // Like Iceberg, skip files at or above 75% of the target when grouping by size.
        // Rewriting nearly full files can produce just as many output files.
        long minFileSizeInBytes =
                (long) (compactionTargetSizeInBytes * MIN_FILE_SIZE_DEFAULT_RATIO);
        List<List<FileScanTask>> groups = new ArrayList<>();
        List<FileScanTask> small = new ArrayList<>();
        List<FileScanTask> medium = new ArrayList<>();
        List<FileScanTask> large = new ArrayList<>();
        for (FileScanTask task : files) {
            if (cancelled) {
                throw new CancellationException();
            }
            if (skipRemainingGroups) {
                return Collections.emptyList();
            }
            // The bucket filter is exact only for the current partition spec.
            if (task.file().specId() != table.spec().specId()) {
                continue;
            }
            // Reclaim space by rewriting a file on its own, regardless of size, when committed
            // deletes cover more than 20% of its rows.
            if (committedDeleteCount(task) > task.file().recordCount() / 5) {
                groups.add(Collections.singletonList(task));
                continue;
            }

            // Keep size tiers separate so small files don't trigger rewrites of larger ones.
            // With a 128 MiB target, merge 5 files below 8 MiB, 4 in [8, 32) MiB or 4 in
            // [32, 96) MiB. Four medium or large files reach at least the next size tier.
            long fileSizeInBytes = task.file().fileSizeInBytes();
            if (fileSizeInBytes < compactionTargetSizeInBytes / 16) {
                small.add(task);
            } else if (fileSizeInBytes < compactionTargetSizeInBytes / 4) {
                medium.add(task);
            } else if (fileSizeInBytes < minFileSizeInBytes) {
                large.add(task);
            }
        }
        addFullGroups(groups, small, MIN_INPUT_FILES_DEFAULT);
        addFullGroups(groups, medium, 4);
        addFullGroups(groups, large, 4);
        return groups;
    }

    private long committedDeleteCount(FileScanTask task) {
        List<DeleteFile> deletes = task.deletes();
        if (deletes.isEmpty()) {
            return 0;
        }
        if (deletes.size() == 1 && ContentFileUtil.isFileScoped(deletes.get(0))) {
            return deletes.get(0).recordCount();
        }
        // Shared delete files can contain positions for other data files.
        EncryptingFileIO io = EncryptingFileIO.combine(table.io(), table.encryption());
        BaseDeleteLoader loader = new BaseDeleteLoader(io::newInputFile, null);
        return loader.loadPositionDeletes(deletes, task.file().location()).cardinality();
    }

    private static List<String> fileLocations(DataFileSet files) {
        return files.stream().map(DataFile::location).collect(Collectors.toList());
    }

    private static void addFullGroups(
            List<List<FileScanTask>> groups, List<FileScanTask> files, int filesPerGroup) {
        for (int i = 0; i + filesPerGroup <= files.size(); i += filesPerGroup) {
            groups.add(files.subList(i, i + filesPerGroup));
        }
    }

    private void rewrite(List<FileScanTask> group) throws IOException {
        Schema schema =
                TableUtil.formatVersion(table) >= 3
                        ? MetadataColumns.schemaWithRowLineage(table.schema())
                        : table.schema();
        Schema projection = TypeUtil.join(schema, new Schema(MetadataColumns.ROW_POSITION));
        FileFormat outputFormat = TaskWriterFactory.fileFormat(table);
        // ORC keeps references to byte arrays until it flushes the batch. Reusing the reader's
        // buffers would let later rows overwrite earlier binary values.
        boolean reuseContainers = outputFormat != FileFormat.ORC;
        IcebergGenericReader reader =
                new IcebergGenericReader(
                        table.newScan().useSnapshot(context.baseSnapshotId()).project(projection),
                        reuseContainers);
        GenericRecordAppendOnlyWriter writer =
                TaskWriterFactory.createAppendWriter(
                        table,
                        schema,
                        outputFormat,
                        context.partition(),
                        context.tableBucket().getBucket());
        boolean complete = false;
        try {
            for (FileScanTask task : group) {
                rewriteRows(task, reader, writer);
            }
            added.addAll(Arrays.asList(writer.complete().dataFiles()));
            complete = true;
        } finally {
            if (!complete) {
                IOUtils.closeQuietly(writer::abort, "Iceberg compaction writer");
            }
        }
        for (FileScanTask task : group) {
            removed.add(task.file());
            // Shared delete files may still apply to data files outside this group.
            for (DeleteFile delete : task.deletes()) {
                if (ContentFileUtil.isFileScoped(delete)) {
                    rewrittenDeleteFiles.add(delete);
                }
            }
        }
    }

    private void rewriteRows(
            FileScanTask task, IcebergGenericReader reader, GenericRecordAppendOnlyWriter writer)
            throws IOException {
        // The Fluss deletion vector marks rows to delete in this Iceberg commit.
        // Skipping them during the rewrite avoids writing separate deletes for this file.
        String name = new FsPath(task.file().location()).getName();
        PositionDeleteIndex positionDeleteIndex = positionDeletes.get(name);
        IcebergRecordAsFlussRow row = new IcebergRecordAsFlussRow();
        DeleteCounter skipped = new DeleteCounter();
        try (CloseableIterable<Record> rows =
                readLiveRows(task, reader, positionDeleteIndex, skipped)) {
            for (Record record : rows) {
                // Sort rewritten rows before all log records for the same key.
                indexBuffer.addRow(
                        encoder.encodeKey(row.replaceIcebergRecord(record)),
                        BEFORE_ALL_LOG_OFFSETS,
                        writer);
                writer.write(record);
            }
        }
        if (positionDeleteIndex != null && skipped.get() != positionDeleteIndex.cardinality()) {
            throw new ValidationException(
                    "Delete count mismatch for %s, expected %d, skipped %d",
                    task.file().location(), positionDeleteIndex.cardinality(), skipped.get());
        }
    }

    private CloseableIterable<Record> readLiveRows(
            FileScanTask task,
            IcebergGenericReader reader,
            @Nullable PositionDeleteIndex positionDeleteIndex,
            DeleteCounter skipped) {
        return Deletes.filterDeleted(
                reader.open(task),
                record -> {
                    if (cancelled) {
                        throw new CancellationException();
                    }
                    // Use the original file position even when Iceberg has skipped deleted rows.
                    return positionDeleteIndex != null
                            && positionDeleteIndex.isDeleted(
                                    (long) record.getField(MetadataColumns.ROW_POSITION.name()));
                },
                skipped);
    }
}
