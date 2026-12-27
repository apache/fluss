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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.utils.BytesUtils;

import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Helpers for tests of the deletion vector state of primary key buckets. */
final class DeletionVectorsTestUtils {

    private DeletionVectorsTestUtils() {}

    /**
     * Returns the pending deletes in {@code store} in offset order, each as {@link #describe}
     * writes it.
     */
    static List<String> stored(PendingDeletesStore store, Function<byte[], String> keyName)
            throws IOException {
        List<String> stored = new ArrayList<>();
        store.read(
                0,
                Long.MAX_VALUE,
                Integer.MAX_VALUE,
                (offset, supersededVersionOffset, key) ->
                        stored.add(
                                describe(
                                        keyName.apply(BytesUtils.toArray(key)),
                                        offset,
                                        supersededVersionOffset)));
        return stored;
    }

    /** Returns the rows of {@code keys} in {@code index}, by data file. */
    static Map<String, Roaring64Bitmap> lookup(PositionIndex index, String... keys)
            throws IOException {
        return index.lookup(
                Arrays.stream(keys)
                        .map(key -> key.getBytes(StandardCharsets.UTF_8))
                        .collect(Collectors.toList()));
    }

    /** Applies the next batch and returns its keys whose superseded versions are in the lake. */
    static List<byte[]> applyNextBatch(PendingDeletes pendingDeletes, long highWatermark)
            throws IOException {
        PendingDeletes.Batch batch = pendingDeletes.readNextBatch(highWatermark);
        pendingDeletes.apply(batch);
        return batch.keysInLake;
    }

    /** Returns {@code key@offset supersedes supersededVersionOffset}. */
    static String describe(String key, long offset, long supersededVersionOffset) {
        return key + "@" + offset + " supersedes " + supersededVersionOffset;
    }
}
