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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.client.metadata.DeletionVectors;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.flink.sink.testutils.TestAdminAdapter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;

import org.junit.jupiter.api.Test;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeletionVectorSplitHandler}. */
class DeletionVectorSplitHandlerTest {

    private static final TablePath TABLE_PATH = TablePath.of("db", "t");
    private static final TableBucket BUCKET = new TableBucket(1L, 0);
    private static final long SNAPSHOT_ID = 7L;

    @Test
    void testFetchDeletionVectorsOfSplitBucketOnBaseLakeSnapshot() {
        DeletionVectorsAdmin admin = new DeletionVectorsAdmin(new CompletableFuture<>());
        DeletionVectorSplitHandler.fetchDeletionVectors(split(5, 10), admin);
        assertThat(admin.requests).containsExactly("db.t " + BUCKET + " " + SNAPSHOT_ID);
    }

    @Test
    void testApplyDeletionVectorsUpdatesStoppingOffset() throws Exception {
        CompletableFuture<DeletionVectors> response = new CompletableFuture<>();
        DeletionVectorSplitHandler handler =
                DeletionVectorSplitHandler.fetchDeletionVectors(
                        split(5, 10), new DeletionVectorsAdmin(response));
        assertThat(handler.tryApplyDeletionVectors(Duration.ZERO)).isNull();
        assertThat(handler.deletionVectorsLoaded()).isFalse();

        // the deletion vectors may end past the split's planned end
        response.complete(deletionVectors(5, 20, bitmap(6L, 8L), Collections.emptyMap()));
        TieringLogSplit split = handler.tryApplyDeletionVectors(Duration.ZERO);
        assertThat(split.getStartingOffset()).isEqualTo(5);
        assertThat(split.getStoppingOffset()).isEqualTo(20);
        assertThat(split.splitId()).isEqualTo(split(5, 10).splitId());
        assertThat(handler.deletionVectorsLoaded()).isTrue();
        assertThat(handler.shouldWrite(6, ChangeType.INSERT)).isFalse();
        assertThat(handler.shouldWrite(7, ChangeType.INSERT)).isTrue();
    }

    @Test
    void testBaseSnapshotIdOfSplitFromOffsetZero() {
        CompletableFuture<DeletionVectors> response = new CompletableFuture<>();
        DeletionVectorsAdmin admin = new DeletionVectorsAdmin(response);
        assertThat(
                        DeletionVectorSplitHandler.fetchDeletionVectors(split(5, 10), admin)
                                .baseSnapshotId())
                .isEqualTo(SNAPSHOT_ID);
        // a bucket tiered from offset 0 has no rows in the lake snapshot
        assertThat(
                        DeletionVectorSplitHandler.fetchDeletionVectors(split(0, 10), admin)
                                .baseSnapshotId())
                .isEqualTo(-1L);
    }

    @Test
    void testRejectDeletionVectorsNotMatchingSplit() {
        Map<String, byte[]> lakeDeletionVectors = Collections.singletonMap("f1", new byte[0]);
        // another lake snapshot
        assertMismatch(
                split(5, 10),
                new DeletionVectors(8L, 5, 10, null, Collections.emptyMap()),
                "not snapshot 7 from 5");
        // another start offset
        assertMismatch(
                split(5, 10),
                deletionVectors(6, 10, null, Collections.emptyMap()),
                "not snapshot 7 from 5");
        // a masked offset outside the split
        assertMismatch(
                split(5, 10),
                deletionVectors(5, 10, bitmap(10L), Collections.emptyMap()),
                "outside [5, 10)");
        // a log deletion vector that is not a bitmap
        assertMismatch(
                split(5, 10),
                deletionVectors(5, 10, new byte[] {1}, Collections.emptyMap()),
                "is not a bitmap");
        // lake deletes for a bucket without rows in the lake
        assertMismatch(
                split(0, 10),
                deletionVectors(0, 10, null, lakeDeletionVectors),
                "has no rows in lake snapshot 7 before offset 0");
    }

    @Test
    void testFetchFailureFailsApply() {
        CompletableFuture<DeletionVectors> response = new CompletableFuture<>();
        response.completeExceptionally(new DeletionVectorsNotReadyException("not ready"));
        DeletionVectorSplitHandler handler =
                DeletionVectorSplitHandler.fetchDeletionVectors(
                        split(5, 10), new DeletionVectorsAdmin(response));
        assertThatThrownBy(() -> handler.tryApplyDeletionVectors(Duration.ZERO))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to fetch the deletion vectors of bucket " + BUCKET)
                .hasCauseInstanceOf(DeletionVectorsNotReadyException.class);
    }

    private static void assertMismatch(
            TieringLogSplit split, DeletionVectors deletionVectors, String message) {
        DeletionVectorSplitHandler handler =
                DeletionVectorSplitHandler.fetchDeletionVectors(
                        split,
                        new DeletionVectorsAdmin(
                                CompletableFuture.completedFuture(deletionVectors)));
        assertThatThrownBy(() -> handler.tryApplyDeletionVectors(Duration.ZERO))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining(message);
        assertThat(handler.deletionVectorsLoaded()).isFalse();
    }

    private static TieringLogSplit split(long startingOffset, long stoppingOffset) {
        return TieringLogSplit.forDeletionVectors(
                TABLE_PATH, BUCKET, null, startingOffset, stoppingOffset, SNAPSHOT_ID);
    }

    private static DeletionVectors deletionVectors(
            long logStartOffset,
            long logEndOffset,
            @Nullable byte[] logDeletionVector,
            Map<String, byte[]> lakeDeletionVectors) {
        return new DeletionVectors(
                SNAPSHOT_ID, logStartOffset, logEndOffset, logDeletionVector, lakeDeletionVectors);
    }

    static byte[] bitmap(Long... values) {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        for (long value : values) {
            bitmap.addLong(value);
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            bitmap.serialize(new DataOutputStream(out));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        return out.toByteArray();
    }

    /** An admin that serves the given deletion vectors and records the requests for them. */
    private static final class DeletionVectorsAdmin extends TestAdminAdapter {

        private final CompletableFuture<DeletionVectors> response;
        private final List<String> requests = new ArrayList<>();

        private DeletionVectorsAdmin(CompletableFuture<DeletionVectors> response) {
            this.response = response;
        }

        @Override
        public CompletableFuture<DeletionVectors> getDeletionVectors(
                TablePath tablePath, TableBucket tableBucket, @Nullable Long snapshotId) {
            requests.add(tablePath + " " + tableBucket + " " + snapshotId);
            return response;
        }
    }
}
