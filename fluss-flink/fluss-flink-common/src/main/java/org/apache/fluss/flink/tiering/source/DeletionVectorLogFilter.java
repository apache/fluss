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

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Filters the log records of a split of a table with deletion vectors through the log deletion
 * vector of its bucket. The log deletion vector holds the offsets of the versions that a change in
 * the split supersedes; those versions and the -U records are not written to the lake. The filter
 * also checks that the split reads each offset once, in order.
 */
final class DeletionVectorLogFilter {

    private final TableBucket bucket;
    private final Roaring64Bitmap maskedOffsets;
    // how many records of the split the filter skipped as masked versions
    private long actualMaskedOffsetCount;
    private long lastOffset = -1;

    DeletionVectorLogFilter(TableBucket bucket, Roaring64Bitmap maskedOffsets) {
        this.bucket = bucket;
        this.maskedOffsets = maskedOffsets;
    }

    /**
     * Returns whether to write a record of the split to the lake writer.
     *
     * @throws DeletionVectorsMismatchException if the log deletion vector masks a -U or a -D
     * @throws IllegalStateException if the split read the offset before
     */
    boolean shouldWrite(long offset, ChangeType changeType)
            throws DeletionVectorsMismatchException {
        checkState(
                offset > lastOffset,
                "The split of bucket %s read offset %s after offset %s.",
                bucket,
                offset,
                lastOffset);
        lastOffset = offset;
        boolean masked = maskedOffsets.contains(offset);
        if (changeType == ChangeType.UPDATE_BEFORE || changeType == ChangeType.DELETE) {
            if (masked) {
                throw mismatch(
                        String.format(
                                "it masks offset %d, a %s record, not a version",
                                offset, changeType.shortString()));
            }
            return changeType == ChangeType.DELETE;
        }
        if (masked) {
            actualMaskedOffsetCount++;
            return false;
        }
        return true;
    }

    /**
     * Checks, once the split is read, that the reader read a version at every masked offset.
     *
     * @throws DeletionVectorsMismatchException if it did not
     */
    void validateMaskCoverage() throws DeletionVectorsMismatchException {
        long expectedMaskedOffsetCount = maskedOffsets.getLongCardinality();
        if (actualMaskedOffsetCount != expectedMaskedOffsetCount) {
            throw mismatch(
                    String.format(
                            "it masks %d offsets, but the split read %d of them",
                            expectedMaskedOffsetCount, actualMaskedOffsetCount));
        }
    }

    private DeletionVectorsMismatchException mismatch(String message) {
        return new DeletionVectorsMismatchException(
                String.format(
                        "The log deletion vector of bucket %s does not match the split: %s.",
                        bucket, message));
    }
}
