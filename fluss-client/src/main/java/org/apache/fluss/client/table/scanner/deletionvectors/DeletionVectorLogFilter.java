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

package org.apache.fluss.client.table.scanner.deletionvectors;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;

import org.roaringbitmap.longlong.Roaring64NavigableMap;

import javax.annotation.Nullable;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Filters the log records of a split through the log deletion vector of its bucket, which masks the
 * versions that a later change in the split supersedes.
 */
@Internal
public final class DeletionVectorLogFilter {

    private final TableBucket bucket;
    private final Roaring64NavigableMap maskedOffsets;
    // masked versions the split has read
    private long actualMaskedOffsetCount;
    private long lastOffset = -1;

    /**
     * Creates the filter of a split that reads the log from {@code startOffset} up to {@code
     * endOffset}, exclusive.
     *
     * @param logDeletionVector the serialized log deletion vector, or null if it holds no offsets
     * @throws DeletionVectorsMismatchException if it is not a bitmap of offsets in the split
     */
    public DeletionVectorLogFilter(
            TableBucket bucket,
            long startOffset,
            long endOffset,
            @Nullable byte[] logDeletionVector)
            throws DeletionVectorsMismatchException {
        this.bucket = bucket;
        this.maskedOffsets = DeletionVectorUtils.deserialize(bucket, null, logDeletionVector);
        if (!maskedOffsets.isEmpty()
                && (maskedOffsets.first() < startOffset || maskedOffsets.last() >= endOffset)) {
            throw mismatch(
                    String.format(
                            "it masks offsets from %s to %s, outside [%s, %s)",
                            maskedOffsets.first(), maskedOffsets.last(), startOffset, endOffset));
        }
    }

    /**
     * Returns whether the log deletion vector masks a record of the split.
     *
     * @throws DeletionVectorsMismatchException if it masks a -U or a -D
     * @throws IllegalStateException if the split read the offset before
     */
    public boolean isMarkedAsDeleted(long offset, ChangeType changeType)
            throws DeletionVectorsMismatchException {
        validateOffset(offset);
        if (!maskedOffsets.contains(offset)) {
            return false;
        }
        if (changeType == ChangeType.UPDATE_BEFORE || changeType == ChangeType.DELETE) {
            throw mismatch(
                    String.format(
                            "it masks offset %d, a %s record, not a version",
                            offset, changeType.shortString()));
        }
        actualMaskedOffsetCount++;
        return true;
    }

    /**
     * Checks, once the split is read, that it had a version at every masked offset.
     *
     * @throws DeletionVectorsMismatchException if it did not
     */
    public void validateMaskCoverage() throws DeletionVectorsMismatchException {
        long expectedMaskedOffsetCount = maskedOffsets.getLongCardinality();
        if (actualMaskedOffsetCount != expectedMaskedOffsetCount) {
            throw mismatch(
                    String.format(
                            "it masks %d offsets, but the split read %d of them",
                            expectedMaskedOffsetCount, actualMaskedOffsetCount));
        }
    }

    private void validateOffset(long offset) {
        checkState(
                offset > lastOffset,
                "The split of bucket %s read offset %s after offset %s.",
                bucket,
                offset,
                lastOffset);
        lastOffset = offset;
    }

    private DeletionVectorsMismatchException mismatch(String message) {
        return new DeletionVectorsMismatchException(
                String.format(
                        "The log deletion vector of bucket %s does not match the split: %s.",
                        bucket, message));
    }
}
