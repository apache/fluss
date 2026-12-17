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

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.PbListOffsetsRespForBucket;
import org.apache.fluss.utils.InstantiationUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests planning, committing and restoring tiering splits. */
class TieringSplitTest {

    @Test
    void testPlanWithLegacyListOffsetsResponse() {
        PbListOffsetsRespForBucket offset = new PbListOffsetsRespForBucket();
        offset.parseFrom(new byte[] {8, 0, 32, 42}); // bucket_id = 0, offset = 42
        TablePath path = TablePath.of("db", "log");
        TableBucket bucket = new TableBucket(7, offset.getBucketId());
        List<TieringSplit> splits = new ArrayList<>();
        TieringSplitGenerator.addLogSplits(
                splits, path, null, bucket, 10, offset.getOffset(), offset.getSplitOffsets(), 1);
        assertThat(splits).containsExactly(new TieringLogSplit(path, bucket, null, 10, 42));
    }

    @Test
    void testGroupConsecutiveSegments() {
        assertThat(splitEnds(1)).containsExactly(10L, 20L, 30L, 40L, 50L, 60L, 65L);
        assertThat(splitEnds(2)).containsExactly(20L, 40L, 60L, 65L);
        assertThat(splitEnds(3)).containsExactly(30L, 60L, 65L);
        assertThat(splitEnds(4)).containsExactly(40L, 65L);
        assertThat(splitEnds(7)).containsExactly(65L);
        assertThat(splitEnds(Integer.MAX_VALUE)).containsExactly(65L);
    }

    private static List<Long> splitEnds(int segmentsPerSplit) {
        List<TieringSplit> splits = new ArrayList<>();
        TieringSplitGenerator.addLogSplits(
                splits,
                TablePath.of("db", "log"),
                null,
                new TableBucket(7, 0),
                5,
                65,
                new long[] {10, 20, 30, 40, 50, 60},
                segmentsPerSplit);
        return splits.stream()
                .map(split -> split.asTieringLogSplit().getStoppingOffset())
                .collect(Collectors.toList());
    }

    @Test
    void testEmptyRangeCanAdvanceButSkippedRangeBlocksCommit() {
        TablePath path = TablePath.of("db", "log");
        TableBucket bucket = new TableBucket(7, 0);
        TieringLogSplit first = TieringLogSplit.range(path, bucket, null, 100, 200, 100);
        TieringLogSplit second = TieringLogSplit.range(path, bucket, null, 200, 300, 100);
        TableBucketWriteResult<String> complete = new TableBucketWriteResult<>(second, "b", 300, 2);
        List<String> aborted = new ArrayList<>();
        TableBucketWriteResult<String> emptyWal =
                new TableBucketWriteResult<>(first, null, 200, -1);
        assertThat(
                        TieringCommitter.selectContiguousRanges(
                                Arrays.asList(complete, emptyWal), aborted))
                .containsExactly(emptyWal, complete);
        assertThat(aborted).isEmpty();
        TableBucketWriteResult<String> skipped = new TableBucketWriteResult<>(first, null, -1, -1);
        assertThat(
                        TieringCommitter.selectContiguousRanges(
                                Arrays.asList(skipped, complete), aborted))
                .isEmpty();
        assertThat(aborted).containsExactly("b");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testJavaSerializationAndCopyPreserveMetadata(boolean snapshotSplit) throws Exception {
        TablePath tablePath = TablePath.of("db", "table");
        TableBucket tableBucket = new TableBucket(1L, 2L, 3);
        TieringSplit split =
                snapshotSplit
                        ? new TieringSnapshotSplit(
                                tablePath, tableBucket, "p1", 4L, 5L, 6, 1, 1000L)
                        : new TieringLogSplit(tablePath, tableBucket, "p1", 4L, 5L, 6, 1, 1000L);
        split.skipCurrentRound();

        TieringSplit restored = InstantiationUtils.clone(split);
        assertThat(restored).isEqualTo(split).isNotSameAs(split);
        assertThat(restored.splitId()).isEqualTo(split.splitId());
        assertThat(restored.shouldSkipCurrentRound()).isTrue();
        assertThat(restored.getSplitIndex()).isEqualTo(1);
        assertThat(restored.getTieringRoundTimestamp()).isEqualTo(1000L);

        TieringSplit copy = restored.copy(restored.getNumberOfSplits());
        assertThat(copy).isEqualTo(restored).isNotSameAs(restored);
        TieringSplit copyWithMetadata = restored.copy(10, 2, 2000L);
        assertThat(copyWithMetadata.getNumberOfSplits()).isEqualTo(10);
        assertThat(copyWithMetadata.getSplitIndex()).isEqualTo(2);
        assertThat(copyWithMetadata.getTieringRoundTimestamp()).isEqualTo(2000L);
        assertThat(copyWithMetadata.shouldSkipCurrentRound()).isTrue();
        assertThat(copyWithMetadata.copy(6, 1, 1000L)).isEqualTo(restored);
    }
}
