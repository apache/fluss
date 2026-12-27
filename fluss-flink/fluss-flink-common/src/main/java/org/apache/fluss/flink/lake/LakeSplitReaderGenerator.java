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

import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.batch.LakeSnapshotAndLogSplitScanner;
import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareLakeSplit;
import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareLakeSplitScanner;
import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareLogSplit;
import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareLogSplitScanner;
import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareSplit;
import org.apache.fluss.flink.lake.reader.LakeSnapshotScanner;
import org.apache.fluss.flink.lake.reader.SeekableLakeSnapshotSplitScanner;
import org.apache.fluss.flink.lake.split.DeletionVectorAwareSourceSplit;
import org.apache.fluss.flink.lake.split.LakeSnapshotAndFlussLogSplit;
import org.apache.fluss.flink.lake.split.LakeSnapshotSplit;
import org.apache.fluss.flink.source.reader.BoundedSplitReader;
import org.apache.fluss.flink.source.split.SourceSplitBase;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collections;
import java.util.Queue;

/** A generator to generate reader for lake split. */
public class LakeSplitReaderGenerator {

    private final Table table;

    private final @Nullable int[] projectedFields;
    private final @Nullable LakeSource<LakeSplit> lakeSource;

    public LakeSplitReaderGenerator(
            Table table,
            @Nullable int[] projectedFields,
            @Nullable LakeSource<LakeSplit> lakeSource) {
        this.table = table;
        this.projectedFields = projectedFields;
        this.lakeSource = lakeSource;
    }

    public void addSplit(SourceSplitBase split, Queue<SourceSplitBase> boundedSplits) {
        if (split instanceof LakeSnapshotSplit || split instanceof DeletionVectorAwareSourceSplit) {
            boundedSplits.add(split);
        } else if (split instanceof LakeSnapshotAndFlussLogSplit) {
            LakeSnapshotAndFlussLogSplit lakeSnapshotAndFlussLogSplit =
                    (LakeSnapshotAndFlussLogSplit) split;
            boolean isStreaming = ((LakeSnapshotAndFlussLogSplit) split).isStreaming();
            // if is streaming and lake split not finished, add to it
            if (isStreaming) {
                if (!lakeSnapshotAndFlussLogSplit.isLakeSplitFinished()) {
                    boundedSplits.add(split);
                }
            } else {
                // otherwise, in batch mode, always add it
                boundedSplits.add(split);
            }
        } else {
            throw new UnsupportedOperationException(
                    String.format("The split type of %s is not supported.", split.getClass()));
        }
    }

    public BoundedSplitReader getBoundedSplitScanner(SourceSplitBase split) throws IOException {
        if (split instanceof LakeSnapshotSplit) {
            LakeSnapshotSplit lakeSnapshotSplit = (LakeSnapshotSplit) split;
            LakeSnapshotScanner lakeSnapshotScanner =
                    new LakeSnapshotScanner(lakeSource, lakeSnapshotSplit);
            return new BoundedSplitReader(
                    lakeSnapshotScanner, lakeSnapshotSplit.getRecordsToSkip());
        } else if (split instanceof LakeSnapshotAndFlussLogSplit) {
            LakeSnapshotAndFlussLogSplit lakeSplit = (LakeSnapshotAndFlussLogSplit) split;
            return new BoundedSplitReader(getBatchScanner(lakeSplit), lakeSplit.getRecordsToSkip());
        } else if (split instanceof DeletionVectorAwareSourceSplit) {
            DeletionVectorAwareSourceSplit sourceSplit = (DeletionVectorAwareSourceSplit) split;
            return new BoundedSplitReader(
                    getBatchScanner(sourceSplit.getSplit()), sourceSplit.getRecordsToSkip());
        } else {
            throw new UnsupportedOperationException(
                    String.format("The split type of %s is not supported.", split.getClass()));
        }
    }

    private BatchScanner getBatchScanner(DeletionVectorAwareSplit split) throws IOException {
        if (split instanceof DeletionVectorAwareLakeSplit) {
            return new DeletionVectorAwareLakeSplitScanner(
                    lakeSource, (DeletionVectorAwareLakeSplit) split);
        }
        return new DeletionVectorAwareLogSplitScanner(
                table, (DeletionVectorAwareLogSplit) split, projectedFields);
    }

    private BatchScanner getBatchScanner(LakeSnapshotAndFlussLogSplit lakeSplit) {
        BatchScanner lakeBatchScanner;
        if (lakeSplit.isStreaming()) {
            lakeBatchScanner =
                    new SeekableLakeSnapshotSplitScanner(
                            lakeSource,
                            lakeSplit.getLakeSplits() == null
                                    ? Collections.emptyList()
                                    : lakeSplit.getLakeSplits(),
                            lakeSplit.getCurrentLakeSplitIndex());

        } else {
            long stoppingOffset =
                    lakeSplit
                            .getStoppingOffset()
                            .orElseThrow(
                                    () ->
                                            new RuntimeException(
                                                    "StoppingOffset is null for split: "
                                                            + lakeSplit));
            lakeBatchScanner =
                    new LakeSnapshotAndLogSplitScanner(
                            table,
                            lakeSource,
                            lakeSplit.getLakeSplits(),
                            lakeSplit.getTableBucket(),
                            lakeSplit.getStartingOffset(),
                            stoppingOffset,
                            projectedFields);
        }
        return lakeBatchScanner;
    }
}
