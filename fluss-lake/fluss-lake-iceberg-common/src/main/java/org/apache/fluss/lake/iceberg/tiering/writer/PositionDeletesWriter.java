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

import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.iceberg.utils.IcebergConversions;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.shaded.guava32.com.google.common.collect.Sets;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.Deletes;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.util.ContentFileUtil;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.Set;

/** Coalesces all calls for a data file and replaces its file-scoped deletes in one round. */
final class PositionDeletesWriter {
    private final Table table;
    private final WriterInitContext context;
    // Multiple deletion vectors can share one physical Puffin file.
    private final Set<String> newDeleteFilePaths = new HashSet<>();
    private final Map<String, PositionDeleteIndex> positions = new HashMap<>();
    private final BaseDeleteLoader loader;

    PositionDeletesWriter(Table table, WriterInitContext context) {
        this.table = table;
        this.context = context;
        this.loader =
                new BaseDeleteLoader(
                        EncryptingFileIO.combine(table.io(), table.encryption())::newInputFile);
    }

    void add(String name, PrimitiveIterator.OfLong rows) throws IOException {
        if (!rows.hasNext()) {
            return;
        }
        PositionDeleteIndex index =
                positions.computeIfAbsent(
                        name,
                        ignored ->
                                Deletes.toPositionIndex(
                                        CloseableIterable.withNoopClose(
                                                Collections.<Long>emptyList())));
        while (rows.hasNext()) {
            long position = rows.nextLong();
            if (position < 0) {
                throw new IOException("Negative row position " + position + " for " + name);
            }
            index.delete(position);
        }
    }

    WriteResult complete() throws IOException {
        WriteResult.Builder result = WriteResult.builder();
        if (positions.isEmpty()) {
            return result.build();
        }
        Map<String, FileScanTask> files = resolveFiles(positions.keySet());
        boolean useDvs = TableUtil.formatVersion(table) >= 3;
        OutputFileFactory outputs =
                OutputFileFactory.builderFor(table, context.tableBucket().getBucket(), 0)
                        .format(useDvs ? FileFormat.PUFFIN : FileFormat.PARQUET)
                        .build();
        if (useDvs) {
            BaseDVFileWriter writer =
                    new BaseDVFileWriter(
                            outputs, path -> previous(files.get(new FsPath(path).getName())));
            for (Map.Entry<String, FileScanTask> entry : files.entrySet()) {
                DataFile file = entry.getValue().file();
                PartitionSpec spec = table.specs().get(file.specId());
                positions
                        .remove(entry.getKey())
                        .forEach(
                                pos ->
                                        writer.delete(
                                                file.location(),
                                                checkedPosition(file, pos),
                                                spec,
                                                file.partition()));
            }
            // If close fails before Iceberg reports the Puffin path, orphan cleanup handles it.
            writer.close();
            DeleteWriteResult deletes = writer.result();
            deletes.deleteFiles().forEach(file -> newDeleteFilePaths.add(file.location()));
            result.addDeleteFiles(deletes.deleteFiles())
                    .addReferencedDataFiles(deletes.referencedDataFiles())
                    .addRewrittenDeleteFiles(deletes.rewrittenDeleteFiles());
        } else {
            for (Map.Entry<String, FileScanTask> entry : files.entrySet()) {
                writePositionFile(
                        outputs, entry.getValue(), positions.remove(entry.getKey()), result);
            }
        }
        return result.build();
    }

    void abort() {
        if (!newDeleteFilePaths.isEmpty()) {
            CatalogUtil.deleteFiles(table.io(), newDeleteFilePaths, "delete file", true);
        }
    }

    private Map<String, FileScanTask> resolveFiles(Set<String> fileNames) throws IOException {
        long snapshotId = context.baseSnapshotId();
        Map<String, FileScanTask> files = new HashMap<>();
        try (CloseableIterable<FileScanTask> tasks = planBucketFiles(snapshotId)) {
            for (FileScanTask task : tasks) {
                String name = new FsPath(task.file().location()).getName();
                if (!fileNames.contains(name)) {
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
        if (files.size() != fileNames.size()) {
            String missing = Sets.difference(fileNames, files.keySet()).iterator().next();
            throw new TableNoLongerTierableException(
                    "Data file " + missing + " is missing from snapshot " + snapshotId, snapshotId);
        }
        return files;
    }

    private CloseableIterable<FileScanTask> planBucketFiles(long snapshotId) {
        if (snapshotId < 0 || table.snapshot(snapshotId) == null) {
            throw new TableNoLongerTierableException(
                    "Missing Iceberg base snapshot " + snapshotId, snapshotId);
        }
        int bucket = context.tableBucket().getBucket();
        String bucketKey = context.tableInfo().getBucketKeys().get(0);
        int numBuckets = context.tableInfo().getNumBuckets();
        return table.newScan()
                .useSnapshot(snapshotId)
                .filter(IcebergConversions.toFilterExpression(table, context.partition(), bucket))
                .filter(Expressions.equal(Expressions.bucket(bucketKey, numBuckets), bucket))
                .planFiles();
    }

    private long checkedPosition(DataFile file, long position) {
        if (position >= file.recordCount()) {
            throw new TableNoLongerTierableException(
                    String.format(
                            "Invalid position %d for %s with %d rows",
                            position, file.location(), file.recordCount()),
                    context.baseSnapshotId());
        }
        return position;
    }

    @Nullable
    private PositionDeleteIndex previous(FileScanTask task) {
        return task.deletes().isEmpty()
                ? null
                : loader.loadPositionDeletes(task.deletes(), task.file().location());
    }

    private void writePositionFile(
            OutputFileFactory outputs,
            FileScanTask task,
            PositionDeleteIndex all,
            WriteResult.Builder result)
            throws IOException {
        DataFile file = task.file();
        String path = file.location();
        PositionDeleteIndex old = previous(task);
        if (old != null) {
            all.merge(old);
        }
        PartitionSpec spec = table.specs().get(file.specId());
        EncryptedOutputFile out = outputs.newOutputFile(spec, file.partition());
        newDeleteFilePaths.add(out.encryptingOutputFile().location());
        PositionDeleteWriter<Record> writer =
                Parquet.writeDeletes(out)
                        .withSpec(spec)
                        .withPartition(file.partition())
                        .withKeyMetadata(out.keyMetadata())
                        .buildPositionWriter();
        PositionDelete<Record> delete = PositionDelete.create();
        try (PositionDeleteWriter<Record> output = writer) {
            all.forEach(pos -> output.write(delete.set(path, checkedPosition(file, pos))));
        }
        result.addDeleteFiles(
                        FileMetadata.deleteFileBuilder(spec)
                                .copy(writer.toDeleteFile())
                                .withReferencedDataFile(path)
                                .build())
                .addReferencedDataFiles(path);
        // A shared file may still be needed by data files outside this round.
        for (DeleteFile previous : task.deletes()) {
            if (ContentFileUtil.isFileScoped(previous)) {
                result.addRewrittenDeleteFiles(previous);
            }
        }
    }
}
