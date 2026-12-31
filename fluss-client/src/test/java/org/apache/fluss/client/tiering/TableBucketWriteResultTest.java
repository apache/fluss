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

import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.writer.StagedBucketProvider;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link TableBucketWriteResult}. */
class TableBucketWriteResultTest {

    private static final TieringSplit SPLIT =
            new TieringLogSplit(
                    TablePath.of("db", "table"),
                    new TableBucket(1, 2L, 0),
                    "p1",
                    5,
                    10,
                    3,
                    false,
                    0,
                    100L,
                    42L);

    @Test
    void testPositionIndexDeltaFromLakeWriteAndFileChange() {
        StagedBucketDelta delta =
                new StagedBucketDelta(
                        SPLIT.getTableBucket(),
                        SPLIT.getBaseLakeSnapshotId(),
                        1,
                        1,
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.singletonList("old.parquet"));
        StagedBucketProvider lakeWrite = () -> delta;
        TableBucketWriteResult<StagedBucketProvider> write =
                TableBucketWriteResult.completed(SPLIT, lakeWrite, 10, -1);
        assertThat(write.writeResult()).isSameAs(lakeWrite);
        assertThat(write.positionIndexDelta()).isSameAs(delta);

        LakeFileChangeSplit split =
                LakeFileChangeSplit.forBucket(
                        SPLIT.getTablePath(),
                        SPLIT.getTableBucket(),
                        SPLIT.getPartitionName(),
                        SPLIT.getBaseLakeSnapshotId(),
                        43L,
                        Collections.emptyList(),
                        delta.getRemovedFiles());
        TableBucketWriteResult<StagedBucketProvider> rewrite =
                TableBucketWriteResult.completed(split, delta);
        assertThat(rewrite.writeResult()).isNull();
        assertThat(rewrite.positionIndexDelta()).isSameAs(delta);
        assertThat(TableBucketWriteResult.empty(split).positionIndexDelta()).isNull();
    }

    @Test
    void testResultsWithoutDataKeepBaseLakeSnapshot() {
        assertThat(TableBucketWriteResult.empty(SPLIT).baseLakeSnapshotId()).isEqualTo(42L);
        assertThat(TableBucketWriteResult.completed(SPLIT, null, 10, -1).baseLakeSnapshotId())
                .isEqualTo(42L);
    }

    @Test
    void testFailureReasonNamesCauses() {
        TableBucketWriteResult<String> result =
                TableBucketWriteResult.failed(
                        SPLIT, new IOException("outer", new IllegalStateException("inner")));
        assertThat(result.failureReason())
                .isEqualTo(
                        "java.io.IOException: outer; caused by"
                                + " java.lang.IllegalStateException: inner");
        assertThat(result.writeResult()).isNull();
        assertThat(result.tableBucket()).isEqualTo(SPLIT.getTableBucket());
        assertThat(result.partitionName()).isEqualTo("p1");
        assertThat(result.numberOfWriteResults()).isEqualTo(3);
        assertThat(result.baseLakeSnapshotId()).isEqualTo(42L);
    }

    @Test
    void testLongFailureReasonIsTruncated() {
        char[] message = new char[100_000];
        Arrays.fill(message, 'x');
        TableBucketWriteResult<String> result =
                TableBucketWriteResult.failed(SPLIT, new IOException(new String(message)));
        assertThat(result.failureReason()).startsWith("java.io.IOException: xxx").hasSize(8192);
    }
}
