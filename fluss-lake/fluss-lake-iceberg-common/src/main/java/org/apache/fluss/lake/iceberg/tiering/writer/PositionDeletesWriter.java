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
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.shaded.guava32.com.google.common.collect.Iterables;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.Tasks;
import org.apache.iceberg.util.ThreadPools;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Writes position deletes and replaces existing file-scoped deletes. */
final class PositionDeletesWriter {
    private final Table table;
    private final WriterInitContext context;
    // Multiple deletion vectors can share one physical Puffin file.
    private final Set<String> newDeleteFilePaths = new HashSet<>();

    PositionDeletesWriter(Table table, WriterInitContext context) {
        this.table = table;
        this.context = context;
    }

    WriteResult complete(Map<FileScanTask, PositionDeleteIndex> deletesByFile) throws IOException {
        WriteResult.Builder result = WriteResult.builder();
        if (deletesByFile.isEmpty()) {
            return result.build();
        }
        Map<String, PositionDeleteIndex> previousDeletes =
                loadPreviousDeletes(deletesByFile.keySet());
        boolean useDvs = TableUtil.formatVersion(table) >= 3;
        OutputFileFactory outputs =
                OutputFileFactory.builderFor(table, context.tableBucket().getBucket(), 0)
                        .format(useDvs ? FileFormat.PUFFIN : FileFormat.PARQUET)
                        .build();
        if (useDvs) {
            BaseDVFileWriter writer = new BaseDVFileWriter(outputs, previousDeletes::remove);
            for (Map.Entry<FileScanTask, PositionDeleteIndex> entry : deletesByFile.entrySet()) {
                DataFile file = entry.getKey().file();
                PartitionSpec spec = table.specs().get(file.specId());
                entry.getValue()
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
            for (Map.Entry<FileScanTask, PositionDeleteIndex> entry : deletesByFile.entrySet()) {
                FileScanTask task = entry.getKey();
                writePositionFile(
                        outputs,
                        task,
                        entry.getValue(),
                        previousDeletes.remove(task.file().location()),
                        result);
            }
        }
        return result.build();
    }

    void abort() {
        if (!newDeleteFilePaths.isEmpty()) {
            CatalogUtil.deleteFiles(table.io(), newDeleteFilePaths, "delete file", true);
        }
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

    private Map<String, PositionDeleteIndex> loadPreviousDeletes(Collection<FileScanTask> files) {
        EncryptingFileIO io = EncryptingFileIO.combine(table.io(), table.encryption());
        // Parallelize across data files. Nested reads must not wait on the same delete pool.
        BaseDeleteLoader loader = new BaseDeleteLoader(io::newInputFile, null);
        Map<String, PositionDeleteIndex> previousDeletes = new ConcurrentHashMap<>();
        // TODO: Benchmark range reads vs. caching shared Puffin files at different ratios of
        // requested DV bytes to total file size.
        Tasks.foreach(Iterables.filter(files, task -> !task.deletes().isEmpty()))
                .executeWith(ThreadPools.getDeleteWorkerPool())
                .stopOnFailure()
                .run(
                        task -> {
                            String path = task.file().location();
                            previousDeletes.put(
                                    path, loader.loadPositionDeletes(task.deletes(), path));
                        });
        return previousDeletes;
    }

    private void writePositionFile(
            OutputFileFactory outputs,
            FileScanTask task,
            PositionDeleteIndex all,
            @Nullable PositionDeleteIndex previousDeletes,
            WriteResult.Builder result)
            throws IOException {
        DataFile file = task.file();
        String path = file.location();
        if (previousDeletes != null) {
            all.merge(previousDeletes);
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
        // Other data files may still reference a shared delete file.
        for (DeleteFile previous : task.deletes()) {
            if (ContentFileUtil.isFileScoped(previous)) {
                result.addRewrittenDeleteFiles(previous);
            }
        }
    }
}
