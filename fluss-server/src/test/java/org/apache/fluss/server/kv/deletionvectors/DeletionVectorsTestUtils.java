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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/** Helpers for tests of the deletion vector state of primary key buckets. */
final class DeletionVectorsTestUtils {

    private DeletionVectorsTestUtils() {}

    /**
     * Returns the pending deletes in {@code store} in offset order, as {@link #describe} describes
     * them, with each key named by {@code keyName}. It reads them a few at a time.
     */
    static List<String> stored(PendingDeletesStore store, Function<byte[], String> keyName)
            throws IOException {
        List<String> stored = new ArrayList<>();
        try (PendingDeletesStore.Cursor cursor = store.cursor(0, Long.MAX_VALUE)) {
            boolean more;
            do {
                more =
                        cursor.next(
                                3,
                                (offset, supersededVersionOffset, key) ->
                                        stored.add(
                                                describe(
                                                        keyName.apply(key),
                                                        offset,
                                                        supersededVersionOffset)));
            } while (more);
        }
        return stored;
    }

    /**
     * Describes an update or delete of {@code key} at {@code offset} as {@code key@offset
     * supersedes v}, where v is the version offset of the value it supersedes.
     */
    static String describe(String key, long offset, long supersededVersionOffset) {
        return key + "@" + offset + " supersedes " + supersededVersionOffset;
    }
}
