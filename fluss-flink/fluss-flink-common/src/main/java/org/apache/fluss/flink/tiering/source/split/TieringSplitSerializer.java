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

package org.apache.fluss.flink.tiering.source.split;

import org.apache.fluss.client.tiering.LakeFileChangeSplit;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.client.tiering.TieringSnapshotSplit;
import org.apache.fluss.client.tiering.TieringSplit;
import org.apache.fluss.flink.tiering.source.TieringSource;
import org.apache.fluss.flink.tiering.source.enumerator.TieringSourceEnumerator;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;

import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.client.tiering.TieringSplit.TIERING_LOG_SPLIT_FLAG;
import static org.apache.fluss.client.tiering.TieringSplit.TIERING_SNAPSHOT_SPLIT_FLAG;

/**
 * A serializer for the {@link FlinkTieringSplit}.
 *
 * <p>This serializer is only used to serialize and deserialize splits sent from {@link
 * TieringSourceEnumerator} to {@link TieringSource} for network transmission. Therefore, it does
 * not need to consider compatibility.
 */
public class TieringSplitSerializer implements SimpleVersionedSerializer<FlinkTieringSplit> {

    public static final TieringSplitSerializer INSTANCE = new TieringSplitSerializer();

    private static final int VERSION_0 = 0;

    private static final ThreadLocal<DataOutputSerializer> SERIALIZER_CACHE =
            ThreadLocal.withInitial(() -> new DataOutputSerializer(64));

    private static final int CURRENT_VERSION = VERSION_0;

    @Override
    public int getVersion() {
        return CURRENT_VERSION;
    }

    @Override
    public byte[] serialize(FlinkTieringSplit flinkSplit) throws IOException {
        final DataOutputSerializer out = SERIALIZER_CACHE.get();
        TieringSplit split = flinkSplit.unwrap();

        byte splitKind = split.splitKind();
        out.writeByte(splitKind);

        // write table path
        TablePath tablePath = split.getTablePath();
        out.writeUTF(tablePath.getDatabaseName());
        out.writeUTF(tablePath.getTableName());

        // write table id
        TableBucket tableBucket = split.getTableBucket();
        out.writeLong(tableBucket.getTableId());

        // write bucket
        out.writeInt(tableBucket.getBucket());

        // write partition
        if (split.getTableBucket().getPartitionId() != null) {
            out.writeBoolean(true);
            out.writeLong(split.getTableBucket().getPartitionId());
            out.writeUTF(split.getPartitionName());
        } else {
            out.writeBoolean(false);
        }

        // write number of splits
        out.writeInt(split.getNumberOfSplits());
        // write skipCurrentRound
        out.writeBoolean(split.shouldSkipCurrentRound());
        // write split metadata for this tiering round
        out.writeInt(split.getSplitIndex());
        out.writeLong(split.getTieringRoundTimestamp());
        out.writeLong(split.getBaseLakeSnapshotId());
        if (split.isTieringSnapshotSplit()) {
            // Snapshot split
            TieringSnapshotSplit tieringSnapshotSplit = split.asTieringSnapshotSplit();
            // write snapshot id
            out.writeLong(tieringSnapshotSplit.getSnapshotId());
            // write log offset of snapshot
            out.writeLong(tieringSnapshotSplit.getLogOffsetOfSnapshot());
        } else if (split instanceof LakeFileChangeSplit) {
            LakeFileChangeSplit fileChangeSplit = (LakeFileChangeSplit) split;
            out.writeLong(fileChangeSplit.getTargetLakeSnapshotId());
            out.writeInt(fileChangeSplit.getAddedFileSplits().size());
            for (byte[] task : fileChangeSplit.getAddedFileSplits()) {
                out.writeInt(task.length);
                out.write(task);
            }
            out.writeInt(fileChangeSplit.getRemovedFileNames().size());
            for (String file : fileChangeSplit.getRemovedFileNames()) {
                out.writeUTF(file);
            }
        } else {
            // Log split
            TieringLogSplit tieringLogSplit = split.asTieringLogSplit();
            // write starting offset
            out.writeLong(tieringLogSplit.getStartingOffset());
            // write stopping offset
            out.writeLong(tieringLogSplit.getStoppingOffset());
        }

        final byte[] result = out.getCopyOfBuffer();
        out.clear();
        return result;
    }

    @Override
    public FlinkTieringSplit deserialize(int version, byte[] serialized) throws IOException {
        if (version != VERSION_0) {
            throw new IOException("Unknown version " + version);
        }
        final DataInputDeserializer in = new DataInputDeserializer(serialized);

        byte splitKind = in.readByte();

        // deserialize table path
        String databaseName = in.readUTF();
        String tableName = in.readUTF();
        TablePath tablePath = new TablePath(databaseName, tableName);

        // deserialize table id
        long tableId = in.readLong();

        // deserialize table bucket
        int bucketId = in.readInt();

        // deserialize table partition
        Long partitionId = null;
        String partitionName = null;
        if (in.readBoolean()) {
            partitionId = in.readLong();
            partitionName = in.readUTF();
        }
        TableBucket tableBucket = new TableBucket(tableId, partitionId, bucketId);

        // deserialize number of splits
        int numberOfSplits = in.readInt();
        boolean skipCurrentRound = in.readBoolean();
        int splitIndex = in.readInt();
        long tieringRoundTimestamp = in.readLong();
        long baseLakeSnapshotId = in.readLong();

        TieringSplit tieringSplit;
        if (splitKind == TIERING_SNAPSHOT_SPLIT_FLAG) {
            // deserialize snapshot id
            long snapshotId = in.readLong();
            // deserialize log offset of snapshot
            long logOffsetOfSnapshot = in.readLong();
            tieringSplit =
                    new TieringSnapshotSplit(
                            tablePath,
                            tableBucket,
                            partitionName,
                            snapshotId,
                            logOffsetOfSnapshot,
                            numberOfSplits,
                            skipCurrentRound,
                            splitIndex,
                            tieringRoundTimestamp,
                            baseLakeSnapshotId);
        } else if (splitKind == TIERING_LOG_SPLIT_FLAG) {
            // deserialize starting offset
            long startingOffset = in.readLong();
            // deserialize stopping offset
            long stoppingOffset = in.readLong();
            tieringSplit =
                    new TieringLogSplit(
                            tablePath,
                            tableBucket,
                            partitionName,
                            startingOffset,
                            stoppingOffset,
                            numberOfSplits,
                            skipCurrentRound,
                            splitIndex,
                            tieringRoundTimestamp,
                            baseLakeSnapshotId);
        } else if (splitKind == TieringSplit.LAKE_FILE_CHANGE_SPLIT_FLAG) {
            long targetLakeSnapshotId = in.readLong();
            List<byte[]> addedFiles = new ArrayList<>();
            List<String> removedFiles = new ArrayList<>();
            int added = in.readInt();
            for (int i = 0; i < added; i++) {
                byte[] task = new byte[in.readInt()];
                in.readFully(task);
                addedFiles.add(task);
            }
            int removed = in.readInt();
            for (int i = 0; i < removed; i++) {
                removedFiles.add(in.readUTF());
            }
            tieringSplit =
                    new LakeFileChangeSplit(
                            tablePath,
                            tableBucket,
                            partitionName,
                            numberOfSplits,
                            splitIndex,
                            tieringRoundTimestamp,
                            baseLakeSnapshotId,
                            targetLakeSnapshotId,
                            addedFiles,
                            removedFiles);
        } else {
            throw new IOException("Unknown split kind " + splitKind);
        }
        return new FlinkTieringSplit(tieringSplit);
    }
}
