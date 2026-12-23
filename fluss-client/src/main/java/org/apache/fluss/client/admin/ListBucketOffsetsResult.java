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

package org.apache.fluss.client.admin;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.metadata.TableBucket;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

/**
 * Per-bucket results of a batch offset query.
 *
 * @since 1.1
 */
@PublicEvolving
public final class ListBucketOffsetsResult {
    private final Map<TableBucket, CompletableFuture<Long>> futures;

    /** Creates a result from the individual bucket futures. */
    public ListBucketOffsetsResult(Map<TableBucket, CompletableFuture<Long>> futures) {
        this.futures = Collections.unmodifiableMap(new HashMap<>(futures));
    }

    /** Returns the future for a requested bucket, or {@code null} if it was not requested. */
    @Nullable
    public CompletableFuture<Long> bucketResult(TableBucket bucket) {
        return futures.get(bucket);
    }

    /** Returns the individual futures, including those for buckets that failed. */
    public Map<TableBucket, CompletableFuture<Long>> perBucketFutures() {
        return futures;
    }

    /** Returns all offsets, completing exceptionally if any requested bucket failed. */
    public CompletableFuture<Map<TableBucket, Long>> all() {
        return CompletableFuture.allOf(futures.values().toArray(new CompletableFuture[0]))
                .thenApply(
                        ignored ->
                                futures.entrySet().stream()
                                        .collect(
                                                Collectors.toMap(
                                                        Map.Entry::getKey,
                                                        entry -> entry.getValue().join())));
    }
}
