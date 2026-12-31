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
import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorsMismatchException;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.flink.tiering.source.DeletionVectorTestUtils.bitmap;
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
        TestingDeletionVectorsAdmin admin = new TestingDeletionVectorsAdmin();
        fetchDeletionVectors(split(5, 10), admin);
        assertThat(admin.requests).hasSize(1);
        TestingDeletionVectorsAdmin.Request request = admin.requests.get(0);
        assertThat(request.tablePath).isEqualTo(TABLE_PATH);
        assertThat(request.bucket).isEqualTo(BUCKET);
        assertThat(request.snapshotId).isEqualTo(SNAPSHOT_ID);
    }

    @Test
    void testLoadDeletionVectors() throws Exception {
        TestingDeletionVectorsAdmin admin = new TestingDeletionVectorsAdmin();
        DeletionVectorSplitHandler handler = fetchDeletionVectors(split(5, 10), admin);
        assertThat(handler.tryLoadDeletionVectors(Duration.ZERO)).isFalse();

        // the deletion vectors may end past the split's planned end
        admin.response(BUCKET)
                .complete(deletionVectors(5, 20, bitmap(6L, 8L), Collections.emptyMap()));
        assertThat(handler.tryLoadDeletionVectors(Duration.ZERO)).isTrue();
        assertThat(handler.stoppingOffset()).isEqualTo(20);
        assertThat(handler.isLogRangeEmpty()).isFalse();
        assertThat(handler.shouldWrite(insert(6))).isFalse();
        assertThat(handler.shouldWrite(insert(7))).isTrue();
    }

    @Test
    void testWriteDeleteButNotUpdateBefore() throws Exception {
        DeletionVectorSplitHandler handler =
                loadedHandler(split(5, 10), deletionVectors(5, 10, null, Collections.emptyMap()));
        assertThat(handler.shouldWrite(record(5, ChangeType.UPDATE_BEFORE))).isFalse();
        assertThat(handler.shouldWrite(record(6, ChangeType.UPDATE_AFTER))).isTrue();
        assertThat(handler.shouldWrite(record(7, ChangeType.DELETE))).isTrue();
    }

    @Test
    void testDeletionVectorsEndingAtSplitStart() throws Exception {
        DeletionVectorSplitHandler handler =
                loadedHandler(split(5, 10), deletionVectors(5, 5, null, Collections.emptyMap()));
        assertThat(handler.isLogRangeEmpty()).isTrue();
    }

    @Test
    void testNewBucketStartsAtOffsetZero() {
        TestingDeletionVectorsAdmin admin = new TestingDeletionVectorsAdmin();
        assertThat(fetchDeletionVectors(split(EARLIEST_OFFSET, 10), admin).startingOffset())
                .isEqualTo(0);
        assertThat(fetchDeletionVectors(split(5, 10), admin).startingOffset()).isEqualTo(5);
    }

    @Test
    void testOnlyPositionDeletesRequireLakeWriter() throws Exception {
        DeletionVectorSplitHandler handler =
                loadedHandler(split(5, 10), deletionVectors(5, 10, null, Collections.emptyMap()));
        handler.writePositionDeletes(
                () -> {
                    throw new AssertionError("The split has no position deletes.");
                });
    }

    @Test
    void testFinishRejectsMaskedOffsetThatWasNotRead() throws Exception {
        DeletionVectorSplitHandler handler =
                loadedHandler(
                        split(5, 10),
                        deletionVectors(5, 10, bitmap(6L, 8L), Collections.emptyMap()));
        handler.shouldWrite(insert(6));
        assertThatThrownBy(handler::finish).isInstanceOf(DeletionVectorsMismatchException.class);
    }

    @Test
    void testRejectLakeDeletionVectorThatIsNotABitmap() throws Exception {
        DeletionVectorSplitHandler handler =
                loadedHandler(
                        split(5, 10),
                        deletionVectors(
                                5, 10, null, Collections.singletonMap("f1", new byte[] {1})));
        assertThatThrownBy(() -> handler.writePositionDeletes(() -> null))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("deletion vector of data file f1");
    }

    @Test
    void testRejectDeletionVectorsNotMatchingSplit() throws Exception {
        Map<String, byte[]> lakeDeletionVectors = Collections.singletonMap("f1", new byte[0]);
        // another lake snapshot
        assertMismatch(
                split(5, 10),
                new DeletionVectors(8L, 5, 10, null, Collections.emptyMap()),
                "not lake snapshot 7 from offset 5");
        // another start offset
        assertMismatch(
                split(5, 10),
                deletionVectors(6, 10, null, Collections.emptyMap()),
                "not lake snapshot 7 from offset 5");
        // an end offset before the start offset
        assertMismatch(
                split(5, 10),
                deletionVectors(5, 4, null, Collections.emptyMap()),
                "not lake snapshot 7 from offset 5");
        // masked offsets outside the split
        assertMismatch(
                split(5, 10),
                deletionVectors(5, 10, bitmap(4L), Collections.emptyMap()),
                "outside [5, 10)");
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
                "the bucket has no rows in the lake");
        // lake deletes without a log range that could cause them
        assertMismatch(
                split(5, 10),
                deletionVectors(5, 5, null, lakeDeletionVectors),
                "its log range is empty");
    }

    @Test
    void testFetchFailureFailsLoad() {
        TestingDeletionVectorsAdmin admin = new TestingDeletionVectorsAdmin();
        DeletionVectorSplitHandler handler = fetchDeletionVectors(split(5, 10), admin);
        admin.response(BUCKET)
                .completeExceptionally(new DeletionVectorsNotReadyException("not ready"));
        assertThatThrownBy(() -> handler.tryLoadDeletionVectors(Duration.ZERO))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to fetch the deletion vectors of bucket " + BUCKET)
                .hasCauseInstanceOf(DeletionVectorsNotReadyException.class);
    }

    private static void assertMismatch(
            TieringLogSplit split, DeletionVectors deletionVectors, String message) {
        assertThatThrownBy(() -> loadedHandler(split, deletionVectors))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining(message);
    }

    private static DeletionVectorSplitHandler loadedHandler(
            TieringLogSplit split, DeletionVectors deletionVectors) throws IOException {
        TestingDeletionVectorsAdmin admin = new TestingDeletionVectorsAdmin();
        admin.response(BUCKET).complete(deletionVectors);
        DeletionVectorSplitHandler handler = fetchDeletionVectors(split, admin);
        assertThat(handler.tryLoadDeletionVectors(Duration.ZERO)).isTrue();
        return handler;
    }

    private static DeletionVectorSplitHandler fetchDeletionVectors(
            TieringLogSplit split, TestingDeletionVectorsAdmin admin) {
        return DeletionVectorSplitHandler.fetchDeletionVectors(split, admin, REQUEST_TIMEOUT);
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

    private static ScanRecord insert(long offset) {
        return record(offset, ChangeType.INSERT);
    }

    private static ScanRecord record(long offset, ChangeType changeType) {
        return new ScanRecord(offset, 0L, changeType, row(1, "a"));
    }

    private static DeletionVectors deletionVectors(
            long logStartOffset,
            long logEndOffset,
            @Nullable byte[] logDeletionVector,
            Map<String, byte[]> lakeDeletionVectors) {
        return new DeletionVectors(
                SNAPSHOT_ID, logStartOffset, logEndOffset, logDeletionVector, lakeDeletionVectors);
    }
}
