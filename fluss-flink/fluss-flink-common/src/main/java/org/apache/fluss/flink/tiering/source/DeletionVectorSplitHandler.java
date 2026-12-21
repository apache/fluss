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

import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.metadata.DeletionVectors;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.utils.ExceptionUtils;

import org.roaringbitmap.longlong.LongIterator;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Tiers one split of a table with deletion vectors. It fetches the deletion vectors of the split's
 * bucket on the split's base lake snapshot from the bucket's leader, which decide where the split
 * ends. The log deletion vector filters the split's log records, and the lake deletion vectors are
 * written to the bucket's lake writer as position deletes.
 *
 * <p>The bitmaps are deserialized here rather than in another module, because the connector jar
 * relocates the bitmap classes, so no method signature between modules can carry them.
 */
final class DeletionVectorSplitHandler {

    private final TieringLogSplit split;
    private final CompletableFuture<DeletionVectors> deletionVectorsFuture;
    // set once the deletion vectors are loaded
    @Nullable private DeletionVectorLogFilter logFilter;
    @Nullable private Map<String, byte[]> lakeDeletionVectors;

    private DeletionVectorSplitHandler(
            TieringLogSplit split, CompletableFuture<DeletionVectors> deletionVectorsFuture) {
        this.split = split;
        this.deletionVectorsFuture = deletionVectorsFuture;
    }

    /** Starts to fetch the deletion vectors of the split's bucket. */
    static DeletionVectorSplitHandler fetchDeletionVectors(TieringLogSplit split, Admin admin) {
        return new DeletionVectorSplitHandler(
                split,
                admin.getDeletionVectors(
                        split.getTablePath(),
                        split.getTableBucket(),
                        split.getBaseLakeSnapshotId()));
    }

    TieringLogSplit split() {
        return split;
    }

    boolean deletionVectorsLoaded() {
        return logFilter != null;
    }

    /**
     * Returns the lake snapshot the split's lake writer writes on, or -1 if the split starts at
     * offset 0: the bucket has no rows in the lake then.
     */
    long baseSnapshotId() {
        return split.getStartingOffset() == 0 ? -1L : split.getBaseLakeSnapshotId();
    }

    /**
     * Waits up to {@code timeout} for the deletion vectors and loads them. Returns the split, which
     * ends where the deletion vectors end, or null if they have not arrived yet.
     *
     * @throws DeletionVectorsMismatchException if they do not match the split
     * @throws InterruptedIOException if the reader is interrupted while waiting
     * @throws IOException if fetching them failed
     */
    @Nullable
    TieringLogSplit tryApplyDeletionVectors(Duration timeout) throws IOException {
        DeletionVectors deletionVectors;
        try {
            deletionVectors = deletionVectorsFuture.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while fetching the deletion vectors.");
        } catch (ExecutionException e) {
            Throwable cause = ExceptionUtils.stripExecutionException(e);
            throw new IOException(
                    String.format(
                            "Failed to fetch the deletion vectors of bucket %s: %s",
                            split.getTableBucket(), cause.getMessage()),
                    cause);
        }
        TableBucket bucket = split.getTableBucket();
        long start = split.getStartingOffset();
        if (deletionVectors.getLakeSnapshotId() != split.getBaseLakeSnapshotId()
                || deletionVectors.getLogStartOffset() != start
                || deletionVectors.getLogEndOffset() < start) {
            throw mismatch(
                    bucket,
                    String.format(
                            "its leader serves snapshot %s from %s to %s, not snapshot %s from %s",
                            deletionVectors.getLakeSnapshotId(),
                            deletionVectors.getLogStartOffset(),
                            deletionVectors.getLogEndOffset(),
                            split.getBaseLakeSnapshotId(),
                            start));
        }
        long end = deletionVectors.getLogEndOffset();
        byte[] logDeletionVector = deletionVectors.getLogDeletionVector();
        Roaring64Bitmap maskedOffsets =
                logDeletionVector == null
                        ? new Roaring64Bitmap()
                        : deserialize(bucket, "log deletion vector", logDeletionVector);
        if (!maskedOffsets.isEmpty()
                && (maskedOffsets.first() < start || maskedOffsets.last() >= end)) {
            throw mismatch(
                    bucket,
                    String.format(
                            "it masks offsets from %s to %s, outside [%s, %s)",
                            maskedOffsets.first(), maskedOffsets.last(), start, end));
        }
        if (!deletionVectors.getLakeDeletionVectors().isEmpty() && baseSnapshotId() < 0) {
            throw mismatch(
                    bucket,
                    String.format(
                            "it deletes rows of lake data files, but the bucket has no rows in"
                                    + " lake snapshot %s before offset %s",
                            split.getBaseLakeSnapshotId(), start));
        }
        logFilter = new DeletionVectorLogFilter(bucket, maskedOffsets);
        lakeDeletionVectors = deletionVectors.getLakeDeletionVectors();
        return split.withStoppingOffset(end);
    }

    /**
     * Returns whether to write a record of the split to the lake writer.
     *
     * @throws DeletionVectorsMismatchException if the log deletion vector masks a -U or a -D
     */
    boolean shouldWrite(long offset, ChangeType changeType)
            throws DeletionVectorsMismatchException {
        return checkNotNull(logFilter).shouldWrite(offset, changeType);
    }

    boolean hasPendingPositionDeletes() {
        return lakeDeletionVectors != null && !lakeDeletionVectors.isEmpty();
    }

    /**
     * Writes the lake deletion vectors to {@code lakeWriter} as position deletes, once the split is
     * read, and checks that the split read a version at every offset the log deletion vector masks.
     *
     * @throws DeletionVectorsMismatchException if the deletion vectors do not match the split
     * @throws IOException if writing the position deletes failed
     */
    void writePositionDeletes(@Nullable LakeWriter<?> lakeWriter) throws IOException {
        checkNotNull(logFilter).validateMaskCoverage();
        if (hasPendingPositionDeletes()) {
            TableBucket bucket = split.getTableBucket();
            for (Map.Entry<String, byte[]> entry : checkNotNull(lakeDeletionVectors).entrySet()) {
                Roaring64Bitmap positions =
                        deserialize(
                                bucket, "deletion vector of " + entry.getKey(), entry.getValue());
                checkNotNull(lakeWriter).writePositionDeletes(entry.getKey(), iterator(positions));
            }
        }
        lakeDeletionVectors = null;
    }

    /** Stops waiting for the deletion vectors, if they have not arrived. */
    void close() {
        deletionVectorsFuture.cancel(false);
    }

    private static Roaring64Bitmap deserialize(TableBucket bucket, String what, byte[] bytes)
            throws DeletionVectorsMismatchException {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        if (bytes.length > 0) {
            try {
                bitmap.deserialize(ByteBuffer.wrap(bytes));
            } catch (IOException | RuntimeException e) {
                throw mismatch(bucket, String.format("its %s is not a bitmap (%s)", what, e));
            }
        }
        return bitmap;
    }

    private static PrimitiveIterator.OfLong iterator(Roaring64Bitmap bitmap) {
        LongIterator positions = bitmap.getLongIterator();
        return new PrimitiveIterator.OfLong() {
            @Override
            public boolean hasNext() {
                return positions.hasNext();
            }

            @Override
            public long nextLong() {
                return positions.next();
            }
        };
    }

    private static DeletionVectorsMismatchException mismatch(TableBucket bucket, String message) {
        return new DeletionVectorsMismatchException(
                String.format(
                        "The deletion vectors of bucket %s do not match the split: %s.",
                        bucket, message));
    }
}
