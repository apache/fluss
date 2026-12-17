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

import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.messages.GetDeletionVectorsRequest;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.rpc.messages.PbLakeDvEntry;

import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A bucket's planned round on lake snapshot S, as its leader serves it in one answer. The round
 * tiers the log from S's readable offset o up to the answer's log end h, which is the round's end.
 * The log mask holds the offsets in [o, h) whose version a change below h supersedes. The deletes
 * are the rows of S's data files whose keys changed in [o, h).
 */
final class RoundView {

    final long end;
    // the round's log mask: the offsets of the versions the round skips
    final Roaring64Bitmap mask;
    // per data file of S, the serialized positions of the rows the round deletes
    final Map<String, byte[]> deletes;

    private RoundView(long end, Roaring64Bitmap mask, Map<String, byte[]> deletes) {
        this.end = end;
        this.mask = mask;
        this.deletes = deletes;
    }

    /**
     * Returns the request for the deletion vectors of the split's round, on the round's snapshot.
     */
    static GetDeletionVectorsRequest request(TieringLogSplit split) {
        TableBucket tableBucket = split.getTableBucket();
        GetDeletionVectorsRequest request =
                new GetDeletionVectorsRequest()
                        .setTableId(tableBucket.getTableId())
                        .setBucketId(tableBucket.getBucket())
                        .setRequestedSnapshotId(split.getRoundSnapshotId());
        if (tableBucket.getPartitionId() != null) {
            request.setPartitionId(tableBucket.getPartitionId());
        }
        return request;
    }

    /**
     * Returns the round of {@code split} as {@code response} serves it.
     *
     * @throws DeletionVectorsMismatchException if the answer is for a different round: another
     *     snapshot or start offset, or it masks offsets outside the round
     */
    static RoundView of(TieringLogSplit split, GetDeletionVectorsResponse response)
            throws DeletionVectorsMismatchException {
        TableBucket tableBucket = split.getTableBucket();
        long snapshotId = split.getRoundSnapshotId();
        long start = split.getStartingOffset();
        if (!response.hasReadableSnapshotId()
                || response.getReadableSnapshotId() != snapshotId
                || !response.hasLogStartOffset()
                || response.getLogStartOffset() != start
                || !response.hasLogEndOffset()
                || response.getLogEndOffset() < start) {
            throw mismatch(
                    tableBucket,
                    String.format(
                            "its leader serves snapshot %s from %s to %s, not snapshot %s from %s",
                            response.hasReadableSnapshotId()
                                    ? response.getReadableSnapshotId()
                                    : null,
                            response.hasLogStartOffset() ? response.getLogStartOffset() : null,
                            response.hasLogEndOffset() ? response.getLogEndOffset() : null,
                            snapshotId,
                            start));
        }
        long end = response.getLogEndOffset();
        Roaring64Bitmap mask = new Roaring64Bitmap();
        if (response.hasLogDvBitmap()) {
            mask = deserialize(tableBucket, "log mask", response.getLogDvBitmap());
            if (!mask.isEmpty() && (mask.first() < start || mask.last() >= end)) {
                throw mismatch(
                        tableBucket,
                        String.format(
                                "it masks offsets from %s to %s, outside [%s, %s)",
                                mask.first(), mask.last(), start, end));
            }
        }
        Map<String, byte[]> deletes = new LinkedHashMap<>();
        for (PbLakeDvEntry entry : response.getLakeDvEntriesList()) {
            if (deletes.put(entry.getFilePath(), entry.getDeletedPositionsBitmap()) != null) {
                throw mismatch(
                        tableBucket,
                        String.format("it names data file %s twice", entry.getFilePath()));
            }
        }
        return new RoundView(end, mask, Collections.unmodifiableMap(deletes));
    }

    /** Returns the heap the round's deletes take until they are fed to the lake writer. */
    long deletesBytes() {
        long bytes = 0;
        for (byte[] positions : deletes.values()) {
            bytes += positions.length;
        }
        return bytes;
    }

    /**
     * Deserializes a bitmap of the answer. It is read here rather than through a helper in another
     * module, because the connector jar relocates the bitmap classes, so no method signature
     * between modules can carry them.
     */
    static Roaring64Bitmap deserialize(TableBucket tableBucket, String what, byte[] bytes)
            throws DeletionVectorsMismatchException {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        if (bytes.length > 0) {
            try {
                bitmap.deserialize(ByteBuffer.wrap(bytes));
            } catch (IOException | RuntimeException e) {
                throw mismatch(tableBucket, String.format("its %s is not a bitmap (%s)", what, e));
            }
        }
        return bitmap;
    }

    private static DeletionVectorsMismatchException mismatch(TableBucket bucket, String what) {
        return new DeletionVectorsMismatchException(
                String.format(
                        "The deletion vectors of the round of bucket %s do not match the round:"
                                + " %s.",
                        bucket, what));
    }
}
