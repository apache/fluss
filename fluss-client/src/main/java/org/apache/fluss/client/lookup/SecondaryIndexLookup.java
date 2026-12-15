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

package org.apache.fluss.client.lookup;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.utils.ExecutorUtils;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import javax.annotation.concurrent.ThreadSafe;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.apache.fluss.utils.ExceptionUtils.stripCompletionException;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Connection-scoped execution and shutdown of two-hop secondary index lookups. */
@ThreadSafe
@Internal
public final class SecondaryIndexLookup {
    private static final String CLOSED =
            "Lookup client closed before the secondary index lookup completed.";
    private final LookupClient client;
    private final int maxCandidates;
    private final ExecutorService worker;
    private final Set<CompletableFuture<LookupResult>> pending = ConcurrentHashMap.newKeySet();
    private final ThreadLocal<Boolean> inCallback = new ThreadLocal<>();

    public SecondaryIndexLookup(Configuration conf, LookupClient client) {
        this.client = client;
        maxCandidates = conf.get(ConfigOptions.CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES);
        checkArgument(
                maxCandidates > 0,
                "%s must be positive.",
                ConfigOptions.CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES.key());
        worker =
                Executors.newSingleThreadExecutor(
                        new ExecutorThreadFactory("fluss-lookup-continuation"));
    }

    CompletableFuture<List<byte[]>> prefixLookup(IndexMetadata index, int bucket, byte[] key) {
        return client.prefixLookup(new IndexPrefixLookupQuery(index, bucket, key, maxCandidates));
    }

    Executor worker() {
        return worker;
    }

    // Keep both executors available until the final recheck has run, including while the
    // first RPC is still in flight. Forced shutdown can otherwise strand a queued lookup.
    CompletableFuture<LookupResult> track(CompletableFuture<LookupResult> lookup) {
        CompletableFuture<LookupResult> result = new CompletableFuture<>();
        pending.add(result);
        if (client.isDraining()) {
            result.completeExceptionally(new IllegalStateException(CLOSED));
        }
        lookup.whenComplete(
                (rows, error) -> {
                    // Synchronous callbacks may close this client on the sender, RPC or worker
                    // thread.
                    boolean nested = inCallback.get() != null;
                    inCallback.set(true);
                    try {
                        if (error == null) {
                            result.complete(rows);
                        } else {
                            result.completeExceptionally(stripCompletionException(error));
                        }
                    } finally {
                        if (!nested) {
                            inCallback.remove();
                        }
                    }
                });
        result.whenComplete((rows, error) -> pending.remove(result));
        return result;
    }

    /** Drains accepted lookups and returns the remaining transport close budget. */
    public Duration drain(Duration timeout) {
        long startNanos = System.nanoTime();
        client.beginDraining();
        long timeoutMillis =
                inCallback.get() != null || !client.canAwaitClose(!pending.isEmpty())
                        ? 0
                        : Math.max(0L, timeout.toMillis());
        if (!pending.isEmpty()) {
            try {
                CompletableFuture.allOf(pending.toArray(new CompletableFuture<?>[0]))
                        .get(timeoutMillis, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException | TimeoutException ignored) {
                // Fail any outstanding requests below.
            }
            for (CompletableFuture<LookupResult> lookup : pending) {
                lookup.completeExceptionally(new IllegalStateException(CLOSED));
            }
        }
        ExecutorUtils.gracefulShutdown(
                remainingMillis(startNanos, timeoutMillis), TimeUnit.MILLISECONDS, worker);
        return Duration.ofMillis(remainingMillis(startNanos, timeoutMillis));
    }

    private static long remainingMillis(long startNanos, long timeoutMillis) {
        if (timeoutMillis == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        return Math.max(0L, timeoutMillis - elapsedMillis);
    }
}
