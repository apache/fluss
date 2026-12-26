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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;
import org.apache.fluss.lake.iceberg.tiering.IcebergWriteResult;
import org.apache.fluss.lake.iceberg.tiering.RecordWriter;
import org.apache.fluss.lake.iceberg.utils.IcebergConversions;
import org.apache.fluss.lake.iceberg.utils.IcebergUtils;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.deletes.Deletes;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.WriteResult;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Predicate;

import static org.apache.fluss.utils.Preconditions.checkState;

/** Streams surviving rows to Iceberg and stages their primary-key positions for the committer. */
public final class DeletionVectorTaskWriter extends RecordWriter {

    // Per-writer index sort budget when the task supplies no shared memory pool.
    private static final long DEFAULT_BUFFER_BYTES = 128L << 20;

    // Identifies the bucket and base snapshot used for both deletes and index staging.
    private final WriterInitContext context;

    // Exposes the file and zero-based row position of the next append, even across file rolls.
    private final GenericRecordAppendOnlyWriter dataWriter;

    // Fluss deletion vectors keyed by data file name in the base snapshot.
    private final Map<String, PositionDeleteIndex> positionDeletes = new HashMap<>();

    // Merges pending and committed position deletes for each data file.
    private final PositionDeletesWriter deleteWriter;

    // Stages this bucket's index changes for the committer to publish.
    private final PositionIndexStore store;

    // Sorts index entries by primary key and log offset, spilling to disk under memory pressure.
    private final PositionIndexBuffer positionIndexBuffer;

    // Encodes the physical primary key shared by live rows and their tombstones.
    private final KeyEncoder keyEncoder;

    @Nullable private final ExecutorService compactionExecutor;
    private final long compactionBufferBytes;
    @Nullable private DeletionVectorCompaction compaction;
    private boolean hasWrittenRecords;

    // Once complete() hands off the files or close() aborts them, further closes are a no-op.
    private boolean closed;

    /** Creates a writer for a primary-key Iceberg table with deletion vectors enabled. */
    public static DeletionVectorTaskWriter create(Table table, WriterInitContext context) {
        ExecutorService compactionExecutor = null;
        if (context.tableInfo().getTableConfig().isDataLakeAutoCompaction()
                && context.baseSnapshotId() >= 0) {
            compactionExecutor =
                    Executors.newSingleThreadExecutor(
                            new ExecutorThreadFactory("iceberg-compact-" + context.tableBucket()));
        }
        return create(table, context, compactionExecutor);
    }

    /** Allows tests to control when the compaction task runs. */
    @VisibleForTesting
    public static DeletionVectorTaskWriter create(
            Table table, WriterInitContext context, @Nullable ExecutorService compactionExecutor) {
        TableInfo info = context.tableInfo();
        if (!info.hasPrimaryKey()
                || IcebergUtils.isLegacyTable(table.schema())
                || TableUtil.formatVersion(table) < 2) {
            throw new InvalidTableException(
                    "Deletion vectors require a clean primary-key Iceberg table with format version 2 or later: "
                            + context.tablePath());
        }
        FsPath positionIndexBaseDir = context.positionIndexDir();
        if (positionIndexBaseDir == null) {
            throw new IllegalArgumentException(
                    "Missing position index directory for " + context.tablePath());
        }
        return new DeletionVectorTaskWriter(
                table,
                context,
                positionIndexBaseDir,
                newKeyEncoder(info),
                compactionExecutor,
                TaskWriterFactory.createAppendWriter(
                        table, context.partition(), context.tableBucket().getBucket()));
    }

    private DeletionVectorTaskWriter(
            Table table,
            WriterInitContext context,
            FsPath positionIndexBaseDir,
            KeyEncoder encoder,
            @Nullable ExecutorService compactionExecutor,
            GenericRecordAppendOnlyWriter dataWriter) {
        super(dataWriter, table, context.tableInfo().getRowType(), context.tableBucket());
        this.context = context;
        this.dataWriter = dataWriter;
        this.deleteWriter = new PositionDeletesWriter(table, context);
        this.keyEncoder = encoder;
        this.compactionExecutor = compactionExecutor;
        String[] ioTmpDirs = context.ioTmpDirs();
        File localTmpDir =
                new File(
                        ioTmpDirs == null || ioTmpDirs.length == 0
                                ? System.getProperty("java.io.tmpdir")
                                : ioTmpDirs[0]);
        this.store = new FlussPositionIndexStore(positionIndexBaseDir, localTmpDir);
        WriterMemoryPool pool = context.writerMemoryPool();
        if (pool == null) {
            pool = new WriterMemoryPool(DEFAULT_BUFFER_BYTES);
        }
        this.positionIndexBuffer = new PositionIndexBuffer(pool, localTmpDir);
        this.compactionBufferBytes = Math.max(1, pool.capacity() / 2);
    }

    @Override
    public void write(LogRecord record) throws IOException {
        if (!hasWrittenRecords && compactionExecutor != null) {
            compaction = startCompaction();
        }
        hasWrittenRecords = true;
        switch (record.getChangeType()) {
            case UPDATE_BEFORE:
                return;
            case DELETE:
                positionIndexBuffer.add(
                        keyEncoder.encodeKey(record.getRow()), record.logOffset(), -1, -1);
                return;
            case INSERT:
            case UPDATE_AFTER:
                positionIndexBuffer.addRow(
                        keyEncoder.encodeKey(record.getRow()), record.logOffset(), dataWriter);
                flussRecordAsIcebergRecord.setFlussRecord(record);
                dataWriter.write(flussRecordAsIcebergRecord);
                return;
            default:
                throw new IOException("Unsupported change type " + record.getChangeType());
        }
    }

    /**
     * Records the zero-based row positions to delete from a file in the base snapshot. Compaction
     * skips these rows if it rewrites the file. Otherwise, {@link #complete()} writes the deletes
     * for the original file.
     */
    @Override
    public void writePositionDeletes(String name, PrimitiveIterator.OfLong positions)
            throws IOException {
        // Compaction can start on the first log record and miss later deletes when deciding
        // which rows to skip and which files need position deletes.
        checkState(
                !hasWrittenRecords,
                "Position deletes must be written before the first log record.");
        if (!positions.hasNext()) {
            return;
        }
        PositionDeleteIndex index =
                positionDeletes.computeIfAbsent(
                        name, ignored -> Deletes.toPositionIndex(CloseableIterable.empty()));
        while (positions.hasNext()) {
            long position = positions.nextLong();
            if (position < 0) {
                throw new IOException("Negative row position " + position + " for " + name);
            }
            index.delete(position);
        }
    }

    @Override
    public IcebergWriteResult complete() throws IOException {
        WriteResult.Builder files = WriteResult.builder().add(dataWriter.complete());
        RewriteDataFileResult rewrite = null;
        if (compaction != null) {
            rewrite = compaction.finish();
            if (rewrite != null) {
                positionIndexBuffer.mergeFrom(compaction.indexBuffer());
                files.addRewrittenDeleteFiles(compaction.rewrittenDeleteFiles());
            }
            files.add(writeDeleteFiles(compaction.filesForPositionDeletes()));
        } else if (!positionDeletes.isEmpty()) {
            files.add(writeDeleteFiles(loadBucketFiles(positionDeletes::containsKey).values()));
        }
        positionDeletes.clear();
        IcebergWriteResult result =
                new IcebergWriteResult(
                        files.build(), icebergTable.specs(), rewrite, stagePositionIndex(rewrite));
        closeResources();
        closed = true;
        return result;
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            if (compaction != null) {
                compaction.abort();
            }
        } finally {
            closeResources();
            deleteWriter.abort();
            dataWriter.abort();
        }
    }

    private void closeResources() {
        if (compactionExecutor != null) {
            compactionExecutor.shutdown();
        }
        if (compaction != null) {
            compaction.indexBuffer().close();
        }
        positionIndexBuffer.close();
    }

    private DeletionVectorCompaction startCompaction() throws IOException {
        DeletionVectorCompaction rewrite =
                new DeletionVectorCompaction(
                        icebergTable,
                        context,
                        positionDeletes,
                        newKeyEncoder(context.tableInfo()),
                        positionIndexBuffer.split(compactionBufferBytes));
        rewrite.start(compactionExecutor, this::loadFilesForCompaction);
        return rewrite;
    }

    private WriteResult writeDeleteFiles(Collection<FileScanTask> files) throws IOException {
        Map<FileScanTask, PositionDeleteIndex> deletesByFile = new HashMap<>();
        for (FileScanTask task : files) {
            String name = new FsPath(task.file().location()).getName();
            deletesByFile.put(task, positionDeletes.get(name));
        }
        return deleteWriter.complete(deletesByFile);
    }

    private Map<String, FileScanTask> loadFilesForCompaction() throws IOException {
        return loadBucketFiles(name -> true);
    }

    private Map<String, FileScanTask> loadBucketFiles(Predicate<String> fileNameFilter)
            throws IOException {
        long snapshotId = context.baseSnapshotId();
        Map<String, FileScanTask> files = new HashMap<>();
        try (CloseableIterable<FileScanTask> tasks = planBucketFiles(snapshotId)) {
            for (FileScanTask task : tasks) {
                String name = new FsPath(task.file().location()).getName();
                if (!fileNameFilter.test(name)) {
                    continue;
                }
                if (files.put(name, task) != null) {
                    throw new TableNoLongerTierableException(
                            "Ambiguous data file " + name + " in snapshot " + snapshotId,
                            snapshotId);
                }
                for (DeleteFile delete : task.deletes()) {
                    if (delete.content() != FileContent.POSITION_DELETES) {
                        throw new TableNoLongerTierableException(
                                "Unexpected equality delete for " + name, snapshotId);
                    }
                }
            }
        }
        for (String name : positionDeletes.keySet()) {
            if (!files.containsKey(name)) {
                throw new TableNoLongerTierableException(
                        "Data file " + name + " is missing from snapshot " + snapshotId,
                        snapshotId);
            }
        }
        return files;
    }

    private CloseableIterable<FileScanTask> planBucketFiles(long snapshotId) throws IOException {
        if (icebergTable.snapshot(snapshotId) == null) {
            icebergTable.refresh();
            if (icebergTable.snapshot(snapshotId) == null) {
                // Catalog lag can hide the base. Leave lineage checks to the committer.
                throw new IOException(
                        "Missing Iceberg base snapshot " + snapshotId + " after refresh");
            }
        }
        String bucketKey = context.tableInfo().getBucketKeys().get(0);
        int numBuckets = context.tableInfo().getNumBuckets();
        // TODO: Track live files across snapshots to avoid replanning manifests for each bucket.
        return icebergTable
                .newScan()
                .useSnapshot(snapshotId)
                .filter(
                        IcebergConversions.toFilterExpression(
                                icebergTable, context.partition(), bucket))
                .filter(Expressions.equal(Expressions.bucket(bucketKey, numBuckets), bucket))
                .planFiles();
    }

    private static KeyEncoder newKeyEncoder(TableInfo info) {
        return KeyEncoder.ofPrimaryKeyEncoder(
                info.getRowType(),
                info.getPhysicalPrimaryKeys(),
                info.getTableConfig(),
                info.isDefaultBucketKey());
    }

    private StagedBucketDelta stagePositionIndex(@Nullable RewriteDataFileResult rewrite)
            throws IOException {
        try (StagedBucketWriter writer =
                store.stageBucket(context.tableBucket(), context.baseSnapshotId())) {
            if (rewrite != null) {
                for (DataFile file : rewrite.deletedDataFiles()) {
                    writer.removeFile(new FsPath(file.location()).getName());
                }
            }
            positionIndexBuffer.writeTo(writer);
            return writer.finish();
        }
    }
}
