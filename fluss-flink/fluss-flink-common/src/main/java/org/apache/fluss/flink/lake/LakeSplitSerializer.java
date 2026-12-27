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

package org.apache.fluss.flink.lake;

import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareLakeSplit;
import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareLogSplit;
import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareSplit;
import org.apache.fluss.flink.lake.split.DeletionVectorAwareSourceSplit;
import org.apache.fluss.flink.lake.split.LakeSnapshotAndFlussLogSplit;
import org.apache.fluss.flink.lake.split.LakeSnapshotSplit;
import org.apache.fluss.flink.source.split.LogSplit;
import org.apache.fluss.flink.source.split.SourceSplitBase;
import org.apache.fluss.flink.source.split.SourceSplitSerializer;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.TableBucket;

import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.flink.lake.split.DeletionVectorAwareSourceSplit.DELETION_VECTOR_AWARE_SPLIT_KIND;
import static org.apache.fluss.flink.lake.split.LakeSnapshotAndFlussLogSplit.LAKE_SNAPSHOT_FLUSS_LOG_SPLIT_KIND;
import static org.apache.fluss.flink.lake.split.LakeSnapshotSplit.LAKE_SNAPSHOT_SPLIT_KIND;

/**
 * A serializer for lake split.
 *
 * <p>The layout of the lake split section is versioned by the enclosing {@link
 * SourceSplitSerializer}, see its version evolution for details.
 */
public class LakeSplitSerializer {

    private final SimpleVersionedSerializer<LakeSplit> sourceSplitSerializer;

    public LakeSplitSerializer(SimpleVersionedSerializer<LakeSplit> sourceSplitSerializer) {
        this.sourceSplitSerializer = sourceSplitSerializer;
    }

    public void serialize(DataOutputSerializer out, SourceSplitBase split) throws IOException {
        out.writeInt(sourceSplitSerializer.getVersion());
        if (split instanceof LakeSnapshotSplit) {
            LakeSnapshotSplit lakeSplit = (LakeSnapshotSplit) split;
            out.writeInt(lakeSplit.getSplitIndex());
            writeBytes(out, sourceSplitSerializer.serialize(lakeSplit.getLakeSplit()));
            out.writeLong(lakeSplit.getRecordsToSkip());
        } else if (split instanceof LakeSnapshotAndFlussLogSplit) {
            // writing file store source split
            LakeSnapshotAndFlussLogSplit lakeSnapshotAndFlussLogSplit =
                    ((LakeSnapshotAndFlussLogSplit) split);
            List<LakeSplit> lakeSplits = lakeSnapshotAndFlussLogSplit.getLakeSplits();
            if (lakeSplits == null) {
                // no snapshot data for the bucket
                out.writeBoolean(false);
            } else {
                out.writeBoolean(true);
                out.writeInt(lakeSplits.size());
                for (LakeSplit lakeSplit : lakeSplits) {
                    writeBytes(out, sourceSplitSerializer.serialize(lakeSplit));
                }
            }
            // writing starting/stopping offset
            out.writeLong(lakeSnapshotAndFlussLogSplit.getStartingOffset());
            out.writeLong(
                    lakeSnapshotAndFlussLogSplit
                            .getStoppingOffset()
                            .orElse(LogSplit.NO_STOPPING_OFFSET));
            out.writeLong(lakeSnapshotAndFlussLogSplit.getRecordsToSkip());
            out.writeInt(lakeSnapshotAndFlussLogSplit.getCurrentLakeSplitIndex());
            out.writeBoolean(lakeSnapshotAndFlussLogSplit.isLakeSplitFinished());
        } else if (split instanceof DeletionVectorAwareSourceSplit) {
            DeletionVectorAwareSourceSplit sourceSplit = (DeletionVectorAwareSourceSplit) split;
            out.writeInt(sourceSplit.getSplitIndex());
            out.writeLong(sourceSplit.getRecordsToSkip());
            serializeDeletionVectorAwareSplit(out, sourceSplit.getSplit());
        } else {
            throw new UnsupportedOperationException(
                    "Unsupported split type: " + split.getClass().getName());
        }
    }

    /**
     * Deserializes a lake split.
     *
     * @param splitKind the kind of the split
     * @param tableBucket the table bucket of the split
     * @param partition the partition name of the split, null for non-partitioned table
     * @param input the input to read the lake split section from
     * @param readRecordsToSkip whether the records to skip of a {@link LakeSnapshotSplit} are
     *     persisted, which depends on the version of the enclosing {@link SourceSplitSerializer}.
     *     If not, the split is read from the beginning.
     */
    public SourceSplitBase deserialize(
            byte splitKind,
            TableBucket tableBucket,
            @Nullable String partition,
            DataInputDeserializer input,
            boolean readRecordsToSkip)
            throws IOException {
        int version = input.readInt();
        if (splitKind == LAKE_SNAPSHOT_SPLIT_KIND) {
            int splitIndex = input.readInt();
            LakeSplit lakeSplit = sourceSplitSerializer.deserialize(version, readBytes(input));
            long recordsToSkip = readRecordsToSkip ? input.readLong() : 0;
            return new LakeSnapshotSplit(
                    tableBucket, partition, lakeSplit, splitIndex, recordsToSkip);
        } else if (splitKind == LAKE_SNAPSHOT_FLUSS_LOG_SPLIT_KIND) {
            List<LakeSplit> lakeSplits = null;
            if (input.readBoolean()) {
                int lakeSplitSize = input.readInt();
                lakeSplits = new ArrayList<>(lakeSplitSize);
                for (int i = 0; i < lakeSplitSize; i++) {
                    lakeSplits.add(sourceSplitSerializer.deserialize(version, readBytes(input)));
                }
            }
            long startingOffset = input.readLong();
            long stoppingOffset = input.readLong();
            long recordsToSkip = input.readLong();
            int splitIndex = input.readInt();
            boolean isLakeSplitFinished = input.readBoolean();
            return new LakeSnapshotAndFlussLogSplit(
                    tableBucket,
                    partition,
                    lakeSplits,
                    startingOffset,
                    stoppingOffset,
                    recordsToSkip,
                    splitIndex,
                    isLakeSplitFinished);
        } else if (splitKind == DELETION_VECTOR_AWARE_SPLIT_KIND) {
            int splitIndex = input.readInt();
            long recordsToSkip = input.readLong();
            return new DeletionVectorAwareSourceSplit(
                    deserializeDeletionVectorAwareSplit(version, tableBucket, input),
                    partition,
                    splitIndex,
                    recordsToSkip);
        } else {
            throw new UnsupportedOperationException("Unsupported split kind: " + splitKind);
        }
    }

    private void serializeDeletionVectorAwareSplit(
            DataOutputSerializer out, DeletionVectorAwareSplit split) throws IOException {
        if (split instanceof DeletionVectorAwareLakeSplit) {
            out.writeBoolean(true);
            DeletionVectorAwareLakeSplit lakeSplit = (DeletionVectorAwareLakeSplit) split;
            writeBytes(out, sourceSplitSerializer.serialize(lakeSplit.getLakeSplit()));
            Map<String, byte[]> deletionVectors = lakeSplit.getDeletionVectors();
            out.writeInt(deletionVectors.size());
            for (Map.Entry<String, byte[]> deletionVector : deletionVectors.entrySet()) {
                out.writeUTF(deletionVector.getKey());
                writeBytes(out, deletionVector.getValue());
            }
        } else {
            out.writeBoolean(false);
            DeletionVectorAwareLogSplit logSplit = (DeletionVectorAwareLogSplit) split;
            out.writeLong(logSplit.getStartOffset());
            out.writeLong(logSplit.getEndOffset());
            byte[] deletionVector = logSplit.getDeletionVector();
            out.writeBoolean(deletionVector != null);
            if (deletionVector != null) {
                writeBytes(out, deletionVector);
            }
        }
    }

    private DeletionVectorAwareSplit deserializeDeletionVectorAwareSplit(
            int lakeSplitVersion, TableBucket tableBucket, DataInputDeserializer input)
            throws IOException {
        if (input.readBoolean()) {
            LakeSplit lakeSplit =
                    sourceSplitSerializer.deserialize(lakeSplitVersion, readBytes(input));
            int deletionVectorCount = input.readInt();
            Map<String, byte[]> deletionVectors = new HashMap<>();
            for (int i = 0; i < deletionVectorCount; i++) {
                deletionVectors.put(input.readUTF(), readBytes(input));
            }
            return new DeletionVectorAwareLakeSplit(tableBucket, lakeSplit, deletionVectors);
        }
        long startOffset = input.readLong();
        long endOffset = input.readLong();
        byte[] deletionVector = input.readBoolean() ? readBytes(input) : null;
        return new DeletionVectorAwareLogSplit(tableBucket, startOffset, endOffset, deletionVector);
    }

    private static void writeBytes(DataOutputSerializer out, byte[] bytes) throws IOException {
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static byte[] readBytes(DataInputDeserializer input) throws IOException {
        byte[] bytes = new byte[input.readInt()];
        input.readFully(bytes);
        return bytes;
    }
}
