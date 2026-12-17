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

import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.lake.iceberg.tiering.IcebergWriteResult;
import org.apache.fluss.lake.iceberg.tiering.RecordWriter;
import org.apache.fluss.lake.iceberg.utils.IcebergUtils;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.encode.KeyEncoder;

import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.io.WriteResult;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.PrimitiveIterator;

/** Streams surviving rows to Iceberg and stages their primary-key positions for the committer. */
public final class DeletionVectorTaskWriter extends RecordWriter {

    // Per-writer index sort budget when the task supplies no shared memory pool.
    private static final long DEFAULT_BUFFER_BYTES = 128L << 20;

    // Identifies the bucket and base snapshot used for both deletes and index staging.
    private final WriterInitContext context;

    // Exposes the file and zero-based row position of the next append, even across file rolls.
    private final GenericRecordAppendOnlyWriter dataWriter;

    // Merges this round's deleted positions with earlier deletes for each affected data file.
    private final PositionDeletesWriter deleteWriter;

    // Stages this bucket's index changes for the committer to publish.
    private final PositionIndexStore store;

    // Sorts index entries by primary key and log offset, spilling to disk under memory pressure.
    private final PositionIndexBuffer buffer;

    // Encodes the physical primary key shared by live rows and their tombstones.
    private final KeyEncoder keyEncoder;

    // Each file's index in this list is its local ID in the staged bucket.
    private final List<String> fileNames = new ArrayList<>();

    // Once complete() hands off the files or close() aborts them, further closes are a no-op.
    private boolean closed;

    /** Creates a writer for a primary-key Iceberg table with deletion vectors enabled. */
    public static DeletionVectorTaskWriter create(Table table, WriterInitContext context) {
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
        KeyEncoder encoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        info.getRowType(),
                        info.getPhysicalPrimaryKeys(),
                        info.getTableConfig(),
                        info.isDefaultBucketKey());
        return new DeletionVectorTaskWriter(
                table,
                context,
                positionIndexBaseDir,
                encoder,
                TaskWriterFactory.createAppendWriter(
                        table, context.partition(), context.tableBucket().getBucket()));
    }

    private DeletionVectorTaskWriter(
            Table table,
            WriterInitContext context,
            FsPath positionIndexBaseDir,
            KeyEncoder encoder,
            GenericRecordAppendOnlyWriter dataWriter) {
        super(dataWriter, table, context.tableInfo().getRowType(), context.tableBucket());
        this.context = context;
        this.dataWriter = dataWriter;
        this.deleteWriter = new PositionDeletesWriter(table, context);
        this.keyEncoder = encoder;
        String[] ioTmpDirs = context.ioTmpDirs();
        File localTmpDir =
                new File(
                        ioTmpDirs == null || ioTmpDirs.length == 0
                                ? System.getProperty("java.io.tmpdir")
                                : ioTmpDirs[0]);
        this.store = new FlussPositionIndexStore(positionIndexBaseDir, localTmpDir);
        WriterMemoryPool pool = context.writerMemoryPool();
        this.buffer =
                new PositionIndexBuffer(
                        pool == null ? new WriterMemoryPool(DEFAULT_BUFFER_BYTES) : pool,
                        localTmpDir);
    }

    @Override
    public void write(LogRecord record) throws IOException {
        switch (record.getChangeType()) {
            case UPDATE_BEFORE:
                return;
            case DELETE:
                buffer.add(keyEncoder.encodeKey(record.getRow()), record.logOffset(), -1, -1);
                return;
            case INSERT:
            case UPDATE_AFTER:
                // Like Iceberg's BaseEqualityDeltaWriter, capture the position before writing.
                // The write may roll the file as soon as it appends this row.
                long position = dataWriter.currentRows();
                if (position == 0) {
                    fileNames.add(new FsPath(dataWriter.currentPath().toString()).getName());
                }
                flussRecordAsIcebergRecord.setFlussRecord(record);
                dataWriter.write(flussRecordAsIcebergRecord);
                buffer.add(
                        keyEncoder.encodeKey(record.getRow()),
                        record.logOffset(),
                        fileNames.size() - 1,
                        position);
                return;
            default:
                throw new IOException("Unsupported change type " + record.getChangeType());
        }
    }

    @Override
    public void writePositionDeletes(String name, PrimitiveIterator.OfLong positions)
            throws IOException {
        deleteWriter.add(name, positions);
    }

    @Override
    public IcebergWriteResult complete() throws IOException {
        try {
            WriteResult dataResult = dataWriter.complete();
            WriteResult deleteResult = deleteWriter.complete();
            WriteResult files = WriteResult.builder().add(dataResult).add(deleteResult).build();
            IcebergWriteResult result =
                    new IcebergWriteResult(files, icebergTable.specs(), null, stagePositionIndex());
            closed = true;
            return result;
        } finally {
            buffer.close();
        }
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        buffer.close();
        deleteWriter.abort();
        dataWriter.abort();
    }

    private StagedBucketDelta stagePositionIndex() throws IOException {
        try (StagedBucketWriter writer =
                store.stageBucket(context.tableBucket(), context.baseSnapshotId())) {
            for (int id = 0; id < fileNames.size(); id++) {
                writer.addFile(id, fileNames.get(id));
            }
            buffer.writeTo(writer);
            return writer.finish();
        }
    }
}
