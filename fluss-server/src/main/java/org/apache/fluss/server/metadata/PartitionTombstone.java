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

package org.apache.fluss.server.metadata;

import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;

/** An immutable snapshot of the deleted partition IDs of one table generation. */
public final class PartitionTombstone {

    public static final PartitionTombstone EMPTY = new PartitionTombstone(new Roaring64Bitmap());

    private final Roaring64Bitmap deletedIds;

    private PartitionTombstone(Roaring64Bitmap deletedIds) {
        deletedIds.runOptimize();
        this.deletedIds = deletedIds;
    }

    public static PartitionTombstone fromBitmapBytes(byte[] bytes) {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        try {
            bitmap.deserialize(ByteBuffer.wrap(bytes));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to decode deleted partition IDs.", e);
        }
        return bitmap.isEmpty() ? EMPTY : new PartitionTombstone(bitmap);
    }

    public PartitionTombstone withDeletedPartition(long partitionId) {
        return new PartitionTombstone(
                Roaring64Bitmap.or(deletedIds, Roaring64Bitmap.bitmapOf(partitionId)));
    }

    /** Serializes the optimized bitmap without mutating this snapshot. */
    public byte[] toBitmapBytes() {
        try {
            byte[] bytes = new byte[Math.toIntExact(deletedIds.serializedSizeInBytes())];
            deletedIds.serialize(ByteBuffer.wrap(bytes));
            return bytes;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to encode deleted partition IDs.", e);
        }
    }

    public boolean isTombstoned(long partitionId) {
        return deletedIds.contains(partitionId);
    }

    /** Returns the deleted partition IDs as an independent array. */
    public long[] toArray() {
        return deletedIds.toArray();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof PartitionTombstone
                && deletedIds.equals(((PartitionTombstone) other).deletedIds);
    }

    @Override
    public int hashCode() {
        return deletedIds.hashCode();
    }

    PartitionTombstone union(PartitionTombstone other) {
        return other == EMPTY || this == other
                ? this
                : new PartitionTombstone(Roaring64Bitmap.or(deletedIds, other.deletedIds));
    }
}
