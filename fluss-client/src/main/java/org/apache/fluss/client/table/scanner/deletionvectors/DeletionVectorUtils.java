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
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import javax.annotation.Nullable;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;

/** Utilities for the serialized deletion vectors a bucket's leader returns. */
@Internal
public final class DeletionVectorUtils {

    private DeletionVectorUtils() {}

    /**
     * Returns the positions of the rows the deletion vector of a data file deletes, ascending. They
     * are longs, not a bitmap, since the client and connector jars relocate the bitmap classes.
     */
    public static PrimitiveIterator.OfLong getDeletedRowPositions(
            TableBucket tableBucket, String dataFileName, byte[] serializedDeletionVector)
            throws DeletionVectorsMismatchException {
        LongIterator positions =
                deserialize(tableBucket, dataFileName, serializedDeletionVector).getLongIterator();
        return new PrimitiveIterator.OfLong() {
            @Override
            public boolean hasNext() {
                return positions.hasNext();
            }

            @Override
            public long nextLong() {
                if (!positions.hasNext()) {
                    throw new NoSuchElementException();
                }
                return positions.next();
            }
        };
    }

    /**
     * Deserializes a deletion vector, to an empty bitmap if it is null.
     *
     * @param dataFileName the data file of a lake deletion vector, or null for the log deletion
     *     vector
     */
    static Roaring64NavigableMap deserialize(
            TableBucket tableBucket,
            @Nullable String dataFileName,
            @Nullable byte[] serializedDeletionVector)
            throws DeletionVectorsMismatchException {
        Roaring64NavigableMap bitmap = new Roaring64NavigableMap();
        if (serializedDeletionVector != null) {
            try {
                bitmap.deserializePortable(
                        new DataInputStream(new ByteArrayInputStream(serializedDeletionVector)));
            } catch (IOException | RuntimeException e) {
                throw new DeletionVectorsMismatchException(
                        String.format(
                                "The %s of bucket %s is not a bitmap.",
                                dataFileName == null
                                        ? "log deletion vector"
                                        : "deletion vector of data file " + dataFileName,
                                tableBucket),
                        e);
            }
        }
        return bitmap;
    }
}
