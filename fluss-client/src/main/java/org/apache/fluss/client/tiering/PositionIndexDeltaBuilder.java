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

package org.apache.fluss.client.tiering;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexBuffer;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.lake.lakestorage.LakeStorage;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.RecordReader;
import org.apache.fluss.lake.source.RowWithPosResult;
import org.apache.fluss.lake.source.SupportsRowPositions;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.utils.CloseableIterator;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Builds position index deltas from lake data file changes. */
@Internal
public final class PositionIndexDeltaBuilder {
    private static final long NO_LOG_OFFSET = -1L;

    private PositionIndexDeltaBuilder() {}

    /**
     * Stages one bucket's removed files and the live primary keys in its replacement files. A
     * removal-only update needs no lake storage or sort buffer.
     */
    public static StagedBucketDelta buildFromFileChanges(
            WriterInitContext context,
            @Nullable LakeStorage lakeStorage,
            List<byte[]> addedFileSplits,
            List<String> removedFileNames)
            throws IOException {
        File tmp = PositionIndexBuffer.tempDirectory(context);
        PositionIndexStore store = new FlussPositionIndexStore(context.positionIndexDir(), tmp);
        try (StagedBucketWriter writer =
                store.stageBucket(context.tableBucket(), context.baseSnapshotId())) {
            removedFileNames.forEach(writer::removeFile);
            if (!addedFileSplits.isEmpty()) {
                TableInfo table = context.tableInfo();
                LakeSource<?> source =
                        checkNotNull(lakeStorage)
                                .createLakeSource(table.getLakeTablePath(), table.getTableConfig());
                try (PositionIndexBuffer buffer =
                        new PositionIndexBuffer(PositionIndexBuffer.memoryPool(context), tmp)) {
                    collectRowPositions(table, source, addedFileSplits, buffer);
                    buffer.writeTo(writer);
                }
            }
            return writer.finish();
        }
    }

    private static <Split extends LakeSplit> void collectRowPositions(
            TableInfo table,
            LakeSource<Split> source,
            List<byte[]> addedFileSplits,
            PositionIndexBuffer buffer)
            throws IOException {
        List<String> keys = table.getPhysicalPrimaryKeys();
        int[] keyIndexes = table.getSchema().getColumnIndexes(keys);
        source.withProject(
                Arrays.stream(keyIndexes)
                        .mapToObj(index -> new int[] {index})
                        .toArray(int[][]::new));
        KeyEncoder encoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        table.getRowType().project(keyIndexes),
                        keys,
                        table.getTableConfig(),
                        table.isDefaultBucketKey());

        SimpleVersionedSerializer<Split> serializer = source.getSplitSerializer();
        int version = serializer.getVersion();
        for (byte[] task : addedFileSplits) {
            Split split = serializer.deserialize(version, task);
            List<String> names = split.fileNames();
            checkState(names != null && !names.isEmpty(), "Missing data file names for split.");
            // Register even files with no live rows.
            Map<String, Integer> fileIds = new HashMap<>();
            for (String name : names) {
                fileIds.put(name, buffer.addFile(checkNotNull(name)));
            }
            try (RecordReader reader = source.createRecordReader(() -> split);
                    CloseableIterator<RowWithPosResult> rows = readWithPositions(reader)) {
                while (rows.hasNext()) {
                    RowWithPosResult row = rows.next();
                    String name = row.getFileName();
                    Integer fileId = fileIds.get(name);
                    checkState(fileId != null, "Unknown data file %s for split %s.", name, names);
                    buffer.add(
                            encoder.encodeKey(row.getRow()), NO_LOG_OFFSET, fileId, row.getPos());
                }
            }
        }
    }

    private static CloseableIterator<RowWithPosResult> readWithPositions(RecordReader reader)
            throws IOException {
        checkState(
                reader instanceof SupportsRowPositions,
                "Lake reader must implement SupportsRowPositions.");
        return ((SupportsRowPositions) reader).readWithPos();
    }
}
