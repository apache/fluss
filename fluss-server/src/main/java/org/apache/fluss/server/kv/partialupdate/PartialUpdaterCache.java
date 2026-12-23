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

package org.apache.fluss.server.kv.partialupdate;

import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.time.Duration;
import java.util.Arrays;

/** The cache for {@link PartialUpdater}. */
@ThreadSafe
public class PartialUpdaterCache {

    private final Cache<String, PartialUpdater> rowPartialUpdaters;

    public PartialUpdaterCache() {
        // currently, the cache is used per-bucket, so we limit the cache size to 5 to have a
        // maximal 5 parallel partial updaters. This is a temporary solution and should be
        // shared across all buckets in the future.
        this.rowPartialUpdaters =
                Caffeine.newBuilder()
                        .maximumSize(5)
                        .expireAfterAccess(Duration.ofMinutes(5))
                        .build();
    }

    /**
     * Returns the cached updater for the schema and target columns, creating it if necessary.
     *
     * @param targetColumns the column indexes to update, or {@code null} for a full-row write
     */
    public PartialUpdater getOrCreatePartialUpdater(
            KvFormat kvFormat,
            short schemaId,
            Schema schema,
            @Nullable int[] targetColumns,
            boolean enforceSequenceGroups) {
        // TODO: extend to tableId and schemaId when the cache is shared across all tables
        return rowPartialUpdaters.get(
                getPartialUpdaterKey(targetColumns, schemaId, enforceSequenceGroups),
                k ->
                        new PartialUpdater(
                                kvFormat, schemaId, schema, targetColumns, enforceSequenceGroups));
    }

    private String getPartialUpdaterKey(
            @Nullable int[] targetColumns, int schemaId, boolean enforceSequenceGroups) {
        return schemaId + "_" + enforceSequenceGroups + "_" + Arrays.toString(targetColumns);
    }
}
