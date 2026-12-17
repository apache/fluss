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

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;

import org.roaringbitmap.longlong.Roaring64Bitmap;

/**
 * The log mask of a bucket's planned round, from the bucket's leader. The reader skips the masked
 * versions, which a change below the round's end supersedes, and the -U records.
 */
final class RoundMask {

    private final TableBucket bucket;
    private final Roaring64Bitmap offsets;
    private final long maskedOffsets;

    // how many records of the round the mask skipped
    private long masked;

    RoundMask(TableBucket bucket, Roaring64Bitmap offsets) {
        this.bucket = bucket;
        this.offsets = offsets;
        this.maskedOffsets = offsets.getLongCardinality();
    }

    long maskedOffsets() {
        return maskedOffsets;
    }

    /** Returns the heap the mask takes. */
    long bytes() {
        return offsets.getLongSizeInBytes();
    }

    /**
     * Returns whether to hand a record of the round to the lake writer.
     *
     * @throws DeletionVectorsMismatchException if the mask masks a -U or a -D
     */
    boolean pass(long offset, ChangeType changeType) throws DeletionVectorsMismatchException {
        boolean isMasked = offsets.contains(offset);
        if (changeType == ChangeType.UPDATE_BEFORE || changeType == ChangeType.DELETE) {
            if (isMasked) {
                throw mismatch(
                        String.format(
                                "it masks offset %d, a %s record, not a version",
                                offset, changeType.shortString()));
            }
            return changeType == ChangeType.DELETE;
        }
        if (isMasked) {
            masked++;
            return false;
        }
        return true;
    }

    /**
     * Checks the round after it has been read: the reader must have read a version at every masked
     * offset.
     *
     * @throws DeletionVectorsMismatchException if the check fails
     */
    void finish() throws DeletionVectorsMismatchException {
        if (masked != maskedOffsets) {
            throw mismatch(
                    String.format(
                            "it masks %d offsets, but the round read %d of them",
                            maskedOffsets, masked));
        }
    }

    private DeletionVectorsMismatchException mismatch(String what) {
        return new DeletionVectorsMismatchException(
                String.format(
                        "The log mask of the round of bucket %s does not match the round: %s.",
                        bucket, what));
    }
}
