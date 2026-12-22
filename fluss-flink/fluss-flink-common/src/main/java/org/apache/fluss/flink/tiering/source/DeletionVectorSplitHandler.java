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
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.concurrent.FutureUtils;
import org.apache.fluss.utils.function.SupplierWithException;

import org.roaringbitmap.longlong.LongIterator;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.client.tiering.TieringSplit.NO_LAKE_SNAPSHOT_ID;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Applies the deletion vectors of one split, which the bucket's leader serves and which decide
 * where the split ends. The log deletion vector filters the split's records, and the lake deletion
 * vectors become position deletes.
 *
 * <p>The bitmaps are deserialized here since the connector jar relocates their classes, so they
 * can't cross a module boundary.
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

    /** Starts to fetch the split's deletion vectors, which fails after {@code requestTimeout}. */
    static DeletionVectorSplitHandler fetchDeletionVectors(
            TieringLogSplit split, Admin admin, Duration requestTimeout) {
        TableBucket bucket = split.getTableBucket();
        CompletableFuture<DeletionVectors> deletionVectorsFuture =
                admin.getDeletionVectors(
                        split.getTablePath(), bucket, split.getBaseLakeSnapshotId());
        // TODO: Remove this once #279 adds RPC request timeouts.
        FutureUtils.orTimeout(
                deletionVectorsFuture,
                requestTimeout.toMillis(),
                TimeUnit.MILLISECONDS,
                String.format(
                        "The leader of bucket %s did not answer within %s ms.",
                        bucket, requestTimeout.toMillis()));
        return new DeletionVectorSplitHandler(split, deletionVectorsFuture);
    }

    TieringLogSplit split() {
        return split;
    }

    /**
     * Returns the offset the split is read from. For a new bucket it is 0, not the earliest offset,
     * so the split fails if a part of the log expired.
     */
    long startingOffset() {
        return split.getStartingOffset() == EARLIEST_OFFSET ? 0 : split.getStartingOffset();
    }

    /**
     * Returns the lake snapshot the lake writer writes on, or -1 for a bucket read from offset 0,
     * which has no rows in the lake yet.
     */
    long baseSnapshotId() {
        return startingOffset() == 0 ? NO_LAKE_SNAPSHOT_ID : split.getBaseLakeSnapshotId();
    }

    /**
     * Waits up to {@code timeout} for the deletion vectors and loads them. Returns the offset the
     * split ends at, or null if they have not arrived yet.
     *
     * @throws DeletionVectorsMismatchException if they do not match the split
     * @throws IOException if fetching them failed
     */
    @Nullable
    Long tryLoadDeletionVectors(Duration timeout) throws IOException {
        TableBucket bucket = split.getTableBucket();
        DeletionVectors deletionVectors;
        try {
            deletionVectors = deletionVectorsFuture.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while fetching the deletion vectors.", e);
        } catch (ExecutionException e) {
            Throwable cause = ExceptionUtils.stripExecutionException(e);
            throw new IOException(
                    String.format(
                            "Failed to fetch the deletion vectors of bucket %s: %s",
                            bucket, cause.getMessage()),
                    cause);
        }
        long start = startingOffset();
        long end = deletionVectors.getLogEndOffset();
        if (deletionVectors.getLakeSnapshotId() != split.getBaseLakeSnapshotId()
                || deletionVectors.getLogStartOffset() != start
                || end < start) {
            throw mismatch(
                    bucket,
                    String.format(
                            "its leader serves snapshot %s from %s to %s, not snapshot %s from %s",
                            deletionVectors.getLakeSnapshotId(),
                            deletionVectors.getLogStartOffset(),
                            end,
                            split.getBaseLakeSnapshotId(),
                            start));
        }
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
        if (!deletionVectors.getLakeDeletionVectors().isEmpty()
                && baseSnapshotId() == NO_LAKE_SNAPSHOT_ID) {
            throw mismatch(
                    bucket,
                    String.format(
                            "it deletes rows of lake data files, but the bucket has no rows in"
                                    + " lake snapshot %s before offset %s",
                            split.getBaseLakeSnapshotId(), start));
        }
        logFilter = new DeletionVectorLogFilter(bucket, maskedOffsets);
        lakeDeletionVectors = deletionVectors.getLakeDeletionVectors();
        return end;
    }

    /**
     * Returns whether to write a record of the split to the lake.
     *
     * @throws DeletionVectorsMismatchException if the log deletion vector masks a -U or a -D
     */
    boolean shouldWrite(ScanRecord record) throws DeletionVectorsMismatchException {
        return checkNotNull(logFilter).shouldWrite(record.logOffset(), record.getChangeType());
    }

    /**
     * Finishes the split once its log is read: checks that every masked offset was read, and writes
     * the lake deletion vectors as position deletes. Asks for the lake writer only if there are
     * any.
     *
     * @throws DeletionVectorsMismatchException if the deletion vectors do not match the split
     * @throws IOException if writing the position deletes failed
     */
    void finish(SupplierWithException<LakeWriter<?>, IOException> lakeWriterSupplier)
            throws IOException {
        checkNotNull(logFilter).validateMaskCoverage();
        for (Map.Entry<String, byte[]> entry : checkNotNull(lakeDeletionVectors).entrySet()) {
            Roaring64Bitmap positions =
                    deserialize(
                            split.getTableBucket(),
                            "deletion vector of " + entry.getKey(),
                            entry.getValue());
            lakeWriterSupplier.get().writePositionDeletes(entry.getKey(), iterator(positions));
        }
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
