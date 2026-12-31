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

package org.apache.fluss.rpc;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * A proxy that adds automatic retry with metadata refresh to {@link RpcGateway} calls.
 *
 * <p>This is designed to solve the stale metadata problem where cached server addresses become
 * invalid (e.g., during rolling upgrades in Kubernetes). When an RPC call fails with a {@link
 * RetriableException}, this proxy triggers a metadata refresh callback and retries the request with
 * potentially updated server addresses.
 *
 * <p>The retry flow for a cluster with stale tablet servers:
 *
 * <ol>
 *   <li>RPC fails with {@link RetriableException} (e.g., connection refused to stale IP)
 *   <li>Metadata refresh is triggered, which loops until a live server is reached or the cluster is
 *       re-initialized from bootstrap servers
 *   <li>The RPC is retried once with the refreshed server addresses
 * </ol>
 *
 * <p>The metadata refresh handles cluster recovery, and the single retry uses the resulting
 * addresses and can absorb transient errors right after a server or leader switch.
 *
 * <p>Concurrent retriers share a single in-flight refresh: when many RPCs fail at once (e.g.,
 * during a rolling upgrade), they all piggyback on the first refresh future instead of each
 * scheduling its own redundant refresh. This avoids piling up N refresh tasks behind the metadata
 * updater's lock and keeps the data plane's table/partition refreshes from queueing behind admin
 * retries.
 */
@Internal
public class RetryableGatewayClientProxy implements InvocationHandler {

    private static final Logger LOG = LoggerFactory.getLogger(RetryableGatewayClientProxy.class);

    private final RpcInvocation rpcInvocation;
    @Nullable private final NodeSelector nodeSelector;
    private final Runnable metadataRefreshAction;
    private final Executor refreshExecutor;
    private final Predicate<Throwable> refreshPredicate;
    private final Predicate<Throwable> retryPredicate;

    /**
     * Holds the currently in-flight metadata refresh, if any. Concurrent retriers piggyback on this
     * future to coalesce duplicate refreshes; once the future completes the reference is cleared so
     * subsequent failures trigger a fresh refresh.
     */
    private final AtomicReference<CompletableFuture<Void>> inFlightRefresh =
            new AtomicReference<>();

    private RetryableGatewayClientProxy(
            RpcInvocation rpcInvocation,
            @Nullable NodeSelector nodeSelector,
            Runnable metadataRefreshAction,
            Executor refreshExecutor,
            Predicate<Throwable> refreshPredicate,
            Predicate<Throwable> retryPredicate) {
        this.rpcInvocation = rpcInvocation;
        this.nodeSelector = nodeSelector;
        this.metadataRefreshAction = metadataRefreshAction;
        this.refreshExecutor = refreshExecutor;
        this.refreshPredicate = refreshPredicate;
        this.retryPredicate = retryPredicate;
    }

    /**
     * Creates a retryable proxy wrapping an existing gateway proxy. On {@link RetriableException},
     * the proxy will invoke {@code metadataRefreshAction} and retry the failed RPC call once.
     *
     * @param delegate the underlying gateway proxy to wrap
     * @param metadataRefreshAction callback to refresh metadata (e.g., update cluster info)
     * @param refreshExecutor executor on which {@code metadataRefreshAction} is run; must NOT be a
     *     Netty event loop and ideally should be a dedicated, single-thread executor (the in-flight
     *     refresh is already coalesced to at most one concurrent task)
     * @param gatewayClass the gateway interface class
     * @param <T> the gateway type
     * @return a retryable gateway proxy
     */
    public static <T extends RpcGateway> T createRetryableGatewayProxy(
            T delegate,
            Runnable metadataRefreshAction,
            Executor refreshExecutor,
            Class<T> gatewayClass) {
        return createRetryableGatewayProxy(
                delegate,
                metadataRefreshAction,
                refreshExecutor,
                RetriableException.class::isInstance,
                RetriableException.class::isInstance,
                gatewayClass);
    }

    /**
     * Creates a proxy that selects a server for each RPC attempt. If the RPC future fails with a
     * {@link RetriableException}, the proxy refreshes metadata and retries once. Use only for calls
     * that are safe to retry.
     *
     * @param client the client used to send RPC requests
     * @param nodeSelector selects the server for each attempt, see {@link NodeSelector}
     * @param metadataRefreshAction callback to refresh metadata
     * @param refreshExecutor executor on which metadata refresh runs, outside Netty event loops
     * @param gatewayClass the gateway interface class
     * @param <T> the gateway type
     * @return a retryable gateway proxy
     */
    public static <T extends RpcGateway> T createRetryableGatewayProxy(
            RpcClient client,
            NodeSelector nodeSelector,
            Runnable metadataRefreshAction,
            Executor refreshExecutor,
            Class<T> gatewayClass) {
        return createProxy(
                (node, method, args) -> GatewayClientProxy.invokeRpc(client, node, method, args),
                checkNotNull(nodeSelector),
                metadataRefreshAction,
                refreshExecutor,
                RetriableException.class::isInstance,
                RetriableException.class::isInstance,
                gatewayClass);
    }

    /**
     * Creates a retryable proxy wrapping an existing gateway proxy. Matching errors refresh
     * metadata, and errors that also match {@code retryPredicate} retry the failed RPC call once.
     *
     * @param delegate the underlying gateway proxy to wrap
     * @param metadataRefreshAction callback to refresh metadata (e.g., update cluster info)
     * @param refreshExecutor executor on which {@code metadataRefreshAction} is run
     * @param refreshPredicate predicate that selects errors which require a metadata refresh
     * @param retryPredicate predicate that selects errors safe to retry
     * @param gatewayClass the gateway interface class
     * @param <T> the gateway type
     * @return a retryable gateway proxy
     */
    public static <T extends RpcGateway> T createRetryableGatewayProxy(
            T delegate,
            Runnable metadataRefreshAction,
            Executor refreshExecutor,
            Predicate<Throwable> refreshPredicate,
            Predicate<Throwable> retryPredicate,
            Class<T> gatewayClass) {
        return createProxy(
                (node, method, args) -> (CompletableFuture<?>) method.invoke(delegate, args),
                null,
                metadataRefreshAction,
                refreshExecutor,
                refreshPredicate,
                retryPredicate,
                gatewayClass);
    }

    private static <T extends RpcGateway> T createProxy(
            RpcInvocation rpcInvocation,
            @Nullable NodeSelector nodeSelector,
            Runnable metadataRefreshAction,
            Executor refreshExecutor,
            Predicate<Throwable> refreshPredicate,
            Predicate<Throwable> retryPredicate,
            Class<T> gatewayClass) {
        ClassLoader classLoader = gatewayClass.getClassLoader();

        @SuppressWarnings("unchecked")
        T proxy =
                (T)
                        Proxy.newProxyInstance(
                                classLoader,
                                new Class<?>[] {gatewayClass},
                                new RetryableGatewayClientProxy(
                                        rpcInvocation,
                                        nodeSelector,
                                        metadataRefreshAction,
                                        refreshExecutor,
                                        refreshPredicate,
                                        retryPredicate));
        return proxy;
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        return invokeWithRetry(method, args, true, null);
    }

    @SuppressWarnings("unchecked")
    private <T> CompletableFuture<T> invokeWithRetry(
            Method method, Object[] args, boolean retry, @Nullable ServerNode failedNode) {
        ServerNode selectedNode;
        CompletableFuture<T> future;
        try {
            selectedNode = nodeSelector == null ? null : nodeSelector.select(failedNode);
            future = (CompletableFuture<T>) rpcInvocation.invoke(selectedNode, method, args);
        } catch (InvocationTargetException e) {
            return FutureUtils.completedExceptionally(e.getCause());
        } catch (Exception e) {
            return FutureUtils.completedExceptionally(e);
        }

        CompletableFuture<T> resultFuture = new CompletableFuture<>();
        future.whenComplete(
                (result, throwable) -> {
                    if (throwable == null) {
                        resultFuture.complete(result);
                        return;
                    }
                    Throwable cause = ExceptionUtils.stripCompletionException(throwable);
                    if (!retry) {
                        resultFuture.completeExceptionally(cause);
                        return;
                    }
                    boolean shouldRetry = retryPredicate.test(cause);
                    boolean shouldRefresh = shouldRetry || refreshPredicate.test(cause);
                    if (!shouldRefresh) {
                        resultFuture.completeExceptionally(cause);
                        return;
                    }
                    LOG.warn(
                            "RPC call {} failed, refreshing metadata{}.",
                            method.getName(),
                            shouldRetry ? " and retrying once" : " without retrying",
                            cause);
                    // Coalesce concurrent refreshes so N parallel failing calls trigger only one
                    // metadata refresh (and one round of MetadataUpdater lock contention).
                    coalescedRefresh()
                            .thenCompose(
                                    ignored ->
                                            shouldRetry
                                                    ? RetryableGatewayClientProxy.this
                                                            .<T>invokeWithRetry(
                                                                    method,
                                                                    args,
                                                                    false,
                                                                    selectedNode)
                                                    : future)
                            .whenComplete(
                                    (retryResult, retryError) -> {
                                        if (retryError != null) {
                                            resultFuture.completeExceptionally(
                                                    ExceptionUtils.stripCompletionException(
                                                            retryError));
                                        } else {
                                            resultFuture.complete(retryResult);
                                        }
                                    });
                });
        return resultFuture;
    }

    /**
     * Returns a future that completes when a metadata refresh has finished. Concurrent callers that
     * arrive while a refresh is in flight all receive the same future and therefore wait on a
     * single shared refresh, instead of each running their own.
     */
    private CompletableFuture<Void> coalescedRefresh() {
        while (true) {
            CompletableFuture<Void> existing = inFlightRefresh.get();
            if (existing != null && !existing.isDone()) {
                return existing;
            }
            CompletableFuture<Void> mine = new CompletableFuture<>();
            if (inFlightRefresh.compareAndSet(existing, mine)) {
                // Run the metadata refresh on the dedicated executor: the failed future is
                // typically completed on a Netty EventLoop (see ServerConnection#close on a
                // connection reset), and refreshClusterUntilAvailable can take the
                // MetadataUpdater lock, issue further RPCs, and back off with sleeps in the
                // bootstrap path -- all of which would freeze every connection sharing that
                // EventLoop if run inline. ForkJoinPool.commonPool() is also unsuitable because
                // commonPool workers are sized for non-blocking CPU work and may even fall back
                // to the caller thread on small containers.
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                metadataRefreshAction.run();
                            } catch (Exception e) {
                                LOG.warn("Failed to refresh metadata during retry", e);
                            } finally {
                                // Complete first so piggybackers proceed, then clear the slot so
                                // future failures start a fresh refresh round.
                                mine.complete(null);
                                inFlightRefresh.compareAndSet(mine, null);
                            }
                        },
                        refreshExecutor);
                return mine;
            }
        }
    }

    /** Selects the server that an RPC attempt is sent to. */
    @FunctionalInterface
    public interface NodeSelector {

        /**
         * Selects the server for the next attempt.
         *
         * @param previousFailedNode {@code null} on the first attempt; on retry, the server the
         *     failed attempt was sent to, so implementations can prefer a different server
         * @return the server to send the request to, or {@code null} if none is available
         */
        @Nullable
        ServerNode select(@Nullable ServerNode previousFailedNode);
    }

    @FunctionalInterface
    private interface RpcInvocation {
        CompletableFuture<?> invoke(@Nullable ServerNode node, Method method, Object[] args)
                throws ReflectiveOperationException;
    }
}
