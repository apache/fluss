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
import org.apache.fluss.client.table.scanner.ScanRecord;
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

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeletionVectorSplitHandler}. */
class DeletionVectorSplitHandlerTest {

    private static final TablePath TABLE_PATH = TablePath.of("db", "t");
    private static final TableBucket BUCKET = new TableBucket(1L, 0);
    private static final long SNAPSHOT_ID = 7L;
    private static final Duration REQUEST_TIMEOUT = Duration.ofMinutes(1);

    @Test
    void testFetchDeletionVectorsOfSplitBucketOnBaseLakeSnapshot() {
        DeletionVectorsAdmin admin = new DeletionVectorsAdmin(new CompletableFuture<>());
        fetchDeletionVectors(split(5, 10), admin);
        assertThat(admin.requests).containsExactly("db.t " + BUCKET + " " + SNAPSHOT_ID);
    }

    @Test
    void testLoadDeletionVectors() throws Exception {
        CompletableFuture<DeletionVectors> response = new CompletableFuture<>();
        DeletionVectorSplitHandler handler =
                fetchDeletionVectors(split(5, 10), new DeletionVectorsAdmin(response));
        assertThat(handler.tryLoadDeletionVectors(Duration.ZERO)).isNull();

        // the deletion vectors may end past the split's planned end
        response.complete(deletionVectors(5, 20, bitmap(6L, 8L), Collections.emptyMap()));
        assertThat(handler.tryLoadDeletionVectors(Duration.ZERO)).isEqualTo(20);
        assertThat(handler.shouldWrite(insert(6))).isFalse();
        assertThat(handler.shouldWrite(insert(7))).isTrue();
    }

    @Test
    void testStartOfNewBucket() throws Exception {
        DeletionVectorsAdmin admin =
                new DeletionVectorsAdmin(
                        CompletableFuture.completedFuture(
                                deletionVectors(0, 10, null, Collections.emptyMap())));
        // the split names the table's lake snapshot, in which the bucket has no rows
        DeletionVectorSplitHandler newBucket =
                fetchDeletionVectors(split(EARLIEST_OFFSET, 10), admin);
        assertThat(newBucket.startingOffset()).isEqualTo(0);
        assertThat(newBucket.baseSnapshotId()).isEqualTo(-1L);
        assertThat(newBucket.tryLoadDeletionVectors(Duration.ZERO)).isEqualTo(10);

        DeletionVectorSplitHandler tieredBucket = fetchDeletionVectors(split(5, 10), admin);
        assertThat(tieredBucket.startingOffset()).isEqualTo(5);
        assertThat(tieredBucket.baseSnapshotId()).isEqualTo(SNAPSHOT_ID);
    }

    @Test
    void testFinishAsksForLakeWriterOnlyForPositionDeletes() throws Exception {
        DeletionVectorSplitHandler handler =
                fetchDeletionVectors(
                        split(5, 10),
                        new DeletionVectorsAdmin(
                                CompletableFuture.completedFuture(
                                        deletionVectors(5, 10, null, Collections.emptyMap()))));
        handler.tryLoadDeletionVectors(Duration.ZERO);
        handler.finish(
                () -> {
                    throw new AssertionError("The split has no position deletes.");
                });
    }

    @Test
    void testFinishRejectsMaskedOffsetThatWasNotRead() throws Exception {
        DeletionVectorSplitHandler handler =
                fetchDeletionVectors(
                        split(5, 10),
                        new DeletionVectorsAdmin(
                                CompletableFuture.completedFuture(
                                        deletionVectors(
                                                5, 10, bitmap(6L, 8L), Collections.emptyMap()))));
        handler.tryLoadDeletionVectors(Duration.ZERO);
        handler.shouldWrite(insert(6));
        assertThatThrownBy(() -> handler.finish(() -> null))
                .isInstanceOf(DeletionVectorsMismatchException.class);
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
    void testFetchFailureFailsLoad() {
        CompletableFuture<DeletionVectors> response = new CompletableFuture<>();
        response.completeExceptionally(new DeletionVectorsNotReadyException("not ready"));
        DeletionVectorSplitHandler handler =
                fetchDeletionVectors(split(5, 10), new DeletionVectorsAdmin(response));
        assertThatThrownBy(() -> handler.tryLoadDeletionVectors(Duration.ZERO))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to fetch the deletion vectors of bucket " + BUCKET)
                .hasCauseInstanceOf(DeletionVectorsNotReadyException.class);
    }

    private static void assertMismatch(
            TieringLogSplit split, DeletionVectors deletionVectors, String message) {
        DeletionVectorSplitHandler handler =
                fetchDeletionVectors(
                        split,
                        new DeletionVectorsAdmin(
                                CompletableFuture.completedFuture(deletionVectors)));
        assertThatThrownBy(() -> handler.tryLoadDeletionVectors(Duration.ZERO))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining(message);
    }

    private static TieringLogSplit split(long startingOffset, long stoppingOffset) {
        return new TieringLogSplit(
                TABLE_PATH,
                BUCKET,
                null,
                startingOffset,
                stoppingOffset,
                1,
                false,
                0,
                0L,
                SNAPSHOT_ID);
    }

    private static DeletionVectorSplitHandler fetchDeletionVectors(
            TieringLogSplit split, DeletionVectorsAdmin admin) {
        return DeletionVectorSplitHandler.fetchDeletionVectors(split, admin, REQUEST_TIMEOUT);
    }

    private static ScanRecord insert(long offset) {
        return new ScanRecord(offset, 0L, ChangeType.INSERT, row(1, "a"));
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
