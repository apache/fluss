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

import org.roaringbitmap.longlong.LongIterator;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.PrimitiveIterator;

/** Utilities for the serialized deletion vectors a bucket's leader returns. */
@Internal
public final class DeletionVectorUtils {

    private DeletionVectorUtils() {}

    /**
     * Returns the row positions the deletion vector of a data file holds, ascending. They are
     * longs, not a bitmap, since the client and connector jars relocate the bitmap classes.
     */
    public static PrimitiveIterator.OfLong getPositions(
            TableBucket bucket, String fileName, byte[] lakeDeletionVector)
            throws DeletionVectorsMismatchException {
        LongIterator positions =
                deserialize(bucket, "deletion vector of " + fileName, lakeDeletionVector)
                        .getLongIterator();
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

    /** Deserializes a deletion vector, to an empty bitmap if {@code bytes} is null. */
    static Roaring64Bitmap deserialize(TableBucket bucket, String what, @Nullable byte[] bytes)
            throws DeletionVectorsMismatchException {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        if (bytes != null && bytes.length > 0) {
            try {
                bitmap.deserialize(ByteBuffer.wrap(bytes));
            } catch (IOException | RuntimeException e) {
                throw new DeletionVectorsMismatchException(
                        String.format(
                                "The deletion vectors of bucket %s do not match the split: its %s"
                                        + " is not a bitmap (%s).",
                                bucket, what, e));
            }
        }
        return bitmap;
    }
}
