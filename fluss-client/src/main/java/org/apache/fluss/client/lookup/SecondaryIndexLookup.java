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
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.utils.ExecutorUtils;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;
import org.apache.fluss.utils.concurrent.FutureUtils;

import javax.annotation.concurrent.ThreadSafe;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.utils.ExceptionUtils.stripCompletionException;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Connection-scoped execution and shutdown of two-hop secondary index lookups. */
@ThreadSafe
@Internal
public final class SecondaryIndexLookup {
    private static final String CLOSED =
            "Lookup client closed before the secondary index lookup completed.";
    final int maxCandidates;
    final ExecutorService worker;
    private volatile Thread workerThread;
    private final Set<CompletableFuture<LookupResult>> pending = ConcurrentHashMap.newKeySet();

    public SecondaryIndexLookup(Configuration conf) {
        maxCandidates = conf.get(ConfigOptions.CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES);
        checkArgument(
                maxCandidates > 0,
                "%s must be positive.",
                ConfigOptions.CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES.key());
        ExecutorThreadFactory factory = new ExecutorThreadFactory("fluss-lookup-continuation");
        worker = Executors.newSingleThreadExecutor(task -> workerThread = factory.newThread(task));
    }

    CompletableFuture<LookupResult> track(CompletableFuture<LookupResult> lookup) {
        CompletableFuture<LookupResult> result = new CompletableFuture<>();
        pending.add(result);
        result.whenComplete((rows, error) -> pending.remove(result));
        if (worker.isShutdown()) {
            result.completeExceptionally(new IllegalStateException(CLOSED));
        }
        lookup.whenComplete(
                (rows, error) ->
                        FutureUtils.doForward(
                                rows,
                                error == null ? null : stripCompletionException(error),
                                result));
        return result;
    }

    public void close(Duration timeout) {
        if (Thread.currentThread() == workerThread) {
            worker.shutdown();
        } else {
            ExecutorUtils.gracefulShutdown(timeout.toMillis(), TimeUnit.MILLISECONDS, worker);
        }
        // Tasks removed from the worker queue cannot complete their dependent futures.
        for (CompletableFuture<LookupResult> result : pending) {
            result.completeExceptionally(new IllegalStateException(CLOSED));
        }
    }
}
