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

/** Helpers for tests of the deletion vector state of primary key buckets. */
final class DeletionVectorsTestUtils {

    private DeletionVectorsTestUtils() {}

    /**
     * Describes a change as {@code key@offset insert}, or as {@code key@offset supersedes v}, where
     * v is the offset of the version it supersedes, or {@code unknown}.
     */
    static String describe(String key, KeyChange change) {
        return change.isInsert()
                ? key + "@" + change.getRecordOffset() + " insert"
                : describe(key, change.getRecordOffset(), change.getSupersededVersionOffset());
    }

    /**
     * Describes an update or delete of {@code key} at {@code offset} that supersedes the version at
     * {@code supersededOffset}, which is negative if the version is unknown.
     */
    static String describe(String key, long offset, long supersededOffset) {
        return key
                + "@"
                + offset
                + " supersedes "
                + (supersededOffset < 0 ? "unknown" : String.valueOf(supersededOffset));
    }
}
