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

package org.apache.fluss.rpc.netty.client;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.exception.AuthenticationException;
import org.apache.fluss.exception.DisconnectException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidServerTypeException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.RetriableAuthenticationException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.ApiVersionsRequest;
import org.apache.fluss.rpc.messages.ApiVersionsResponse;
import org.apache.fluss.rpc.messages.AuthenticateRequest;
import org.apache.fluss.rpc.messages.AuthenticateResponse;
import org.apache.fluss.rpc.messages.CreateTableRequest;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.GetLatestKvSnapshotsRequest;
import org.apache.fluss.rpc.messages.LookupRequest;
import org.apache.fluss.rpc.messages.PrefixLookupRequest;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.messages.ScanKvRequest;
import org.apache.fluss.rpc.messages.UpdateMetadataRequest;
import org.apache.fluss.rpc.metrics.ClientMetricGroup;
import org.apache.fluss.rpc.metrics.ConnectionMetrics;
import org.apache.fluss.rpc.netty.ssl.SslContextFactory;
import org.apache.fluss.rpc.netty.ssl.SslHandshakeListener;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.ApiManager;
import org.apache.fluss.rpc.protocol.ApiMethod;
import org.apache.fluss.rpc.protocol.FetchLogRequestCompat;
import org.apache.fluss.rpc.protocol.MessageCodec;
import org.apache.fluss.rpc.protocol.UpdateMetadataRequestCompat;
import org.apache.fluss.security.auth.ClientAuthenticator;
import org.apache.fluss.shaded.netty4.io.netty.bootstrap.Bootstrap;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.shaded.netty4.io.netty.channel.Channel;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelFuture;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelFutureListener;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelHandlerContext;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelInboundHandlerAdapter;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.NotSslRecordException;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslContext;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslHandler;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslHandshakeCompletionEvent;
import org.apache.fluss.utils.ExponentialBackoff;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayDeque;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.getCreateTableSchema;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.hasHistoricalProduce;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.hasHistoricalPut;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.hasKvMutationType;
import static org.apache.fluss.utils.IOUtils.closeQuietly;

/** Connection to a Netty server used by the {@link NettyClient}. */
@ThreadSafe
final class ServerConnection {
    private static final Logger LOG = LoggerFactory.getLogger(ServerConnection.class);
    private static final short HISTORICAL_PRODUCE_LOG_MIN_VERSION = 1;
    private static final short HISTORICAL_PUT_KV_MIN_VERSION = 3;
    private static final short ALTER_BUCKET_COUNT_MIN_VERSION = 1;
    private static final short BOUNDED_PREFIX_LOOKUP_MIN_VERSION = 2;

    private final ServerNode node;

    // TODO: add max inflight requests limit like Kafka's "max.in.flight.requests.per.connection"
    private final Map<Integer, InflightRequest> inflightRequests = new ConcurrentHashMap<>();
    private final CompletableFuture<Void> closeFuture = new CompletableFuture<>();
    private final ConnectionMetrics connectionMetrics;
    private final ClientAuthenticator authenticator;
    private final ExponentialBackoff backoff;
    @Nullable private final Supplier<SslContext> sslContextSupplier;
    @Nullable private final SslHandshakeListener handshakeListener;
    @Nullable private final String endpointIdentificationAlgorithm;
    private final Object lock = new Object();

    @GuardedBy("lock")
    private final ArrayDeque<PendingRequest> pendingRequests = new ArrayDeque<>();

    @GuardedBy("lock")
    private Channel channel;

    /** Current request number used to assign unique request IDs. */
    @GuardedBy("lock")
    private int requestCount = 0;

    /** server connection state. */
    @GuardedBy("lock")
    private ConnectionState state;

    /** The api versions supported by the remote server. */
    @GuardedBy("lock")
    private ServerApiVersions serverApiVersions;

    @GuardedBy("lock")
    private int retryAuthCount = 0;

    /** The cause the connection closed with, null while it is open. */
    @GuardedBy("lock")
    @Nullable
    private Throwable closeCause;

    ServerConnection(
            Bootstrap bootstrap,
            ServerNode node,
            ClientMetricGroup clientMetricGroup,
            ClientAuthenticator authenticator,
            @Nullable Supplier<SslContext> sslContextSupplier,
            @Nullable SslHandshakeListener handshakeListener,
            @Nullable String endpointIdentificationAlgorithm,
            BiConsumer<ServerConnection, Throwable> closeCallback) {
        this.node = node;
        this.state = ConnectionState.CONNECTING;
        this.connectionMetrics =
                clientMetricGroup.createConnectionMetricGroup(
                        node.uid() + "@" + node.host() + ":" + node.port());
        this.authenticator = authenticator;
        this.backoff = new ExponentialBackoff(100L, 2, 5000L, 0.2);
        this.sslContextSupplier = sslContextSupplier;
        this.handshakeListener = handshakeListener;
        this.endpointIdentificationAlgorithm = endpointIdentificationAlgorithm;
        whenClose(closeCallback);

        // connect and handle should be last in case of other variables are nullable and close
        // callback is not registered when connection established.
        bootstrap
                .connect(node.host(), node.port())
                .addListener(future -> establishConnection((ChannelFuture) future));
    }

    public ServerNode getServerNode() {
        return node;
    }

    public boolean isReady() {
        synchronized (lock) {
            return state == ConnectionState.READY && channel != null && channel.isActive();
        }
    }

    /** Send an RPC request to the server and return a future for the response. */
    public CompletableFuture<ApiMessage> send(ApiKeys apiKey, ApiMessage request) {
        synchronized (lock) {
            if (!state.isReady() && !state.isDisconnected()) {
                PendingRequest pending = new PendingRequest(apiKey, request);
                pendingRequests.add(pending);
                return pending;
            }
            return doSend(apiKey, request, new CompletableFuture<>());
        }
    }

    /** Register a callback to be called when the connection is closed. */
    private void whenClose(BiConsumer<ServerConnection, Throwable> closeCallback) {
        closeFuture.whenComplete((v, throwable) -> closeCallback.accept(this, throwable));
    }

    /** Close the connection. */
    public CompletableFuture<Void> close() {
        return close(new ClosedChannelException());
    }

    private CompletableFuture<Void> close(Throwable cause) {
        synchronized (lock) {
            if (state.isDisconnected()) {
                // the connection has been closed/closing.
                return closeFuture;
            }

            switchState(ConnectionState.DISCONNECTED);
            closeCause = cause;

            // when the remote server shutdowns, the exception may be
            // AnnotatedConnectException/ClosedChannelException/
            // IOException with error message "Connection reset by peer"
            // we warp it to NetworkException which is re-triable
            // which enables clients to retry write/poll
            Throwable requestCause = cause;
            if (cause instanceof IOException) {
                requestCause = new NetworkException("Disconnected from node " + node, cause);
            }
            // notify all the inflight requests
            for (int requestId : inflightRequests.keySet()) {
                InflightRequest request = inflightRequests.remove(requestId);
                if (request != null) {
                    request.responseFuture.completeExceptionally(requestCause);
                }
            }

            // notify all the pending requests
            PendingRequest pending;
            while ((pending = pendingRequests.pollFirst()) != null) {
                pending.completeExceptionally(requestCause);
            }

            if (channel != null) {
                // Close the channel directly, without waiting for the channel to close properly.
                channel.close();
            }

            // TODO all return completeExceptionally will let some test cases blocked, so we
            // need to find why the test cases are blocked and remove the if statement.
            if (cause instanceof ClosedChannelException
                    || cause.getCause() instanceof ConnectException) {
                // the ClosedChannelException and ConnectException is expected.
                closeFuture.complete(null);
            } else {
                closeFuture.completeExceptionally(cause);
            }

            connectionMetrics.close();
        }

        closeQuietly(authenticator);
        return closeFuture;
    }

    // ------------------------------------------------------------------------------------------

    /**
     * Callback when the channel receiving a response or error from server.
     *
     * @see NettyClientHandler
     */
    private final class ResponseCallback implements ClientHandlerCallback {

        @Override
        public ApiMethod getRequestApiMethod(int requestId) {
            InflightRequest inflightRequest = inflightRequests.get(requestId);
            if (inflightRequest != null) {
                return ApiManager.forApiKey(inflightRequest.apiKey);
            } else {
                return null;
            }
        }

        @Override
        public void onRequestResult(int requestId, ApiMessage response) {
            InflightRequest request = inflightRequests.remove(requestId);
            if (request != null && !request.responseFuture.isDone()) {
                connectionMetrics.updateMetricsAfterGetResponse(
                        ApiKeys.forId(request.apiKey),
                        request.requestStartTime,
                        response.totalSize());
                request.responseFuture.complete(response);
            }
        }

        @Override
        public void onRequestFailure(int requestId, Throwable cause) {
            InflightRequest request = inflightRequests.remove(requestId);
            if (request != null && !request.responseFuture.isDone()) {
                connectionMetrics.updateMetricsAfterGetResponse(
                        ApiKeys.forId(request.apiKey), request.requestStartTime, 0);
                request.responseFuture.completeExceptionally(cause);
            }
        }

        @Override
        public void onFailure(Throwable cause) {
            close(cause);
        }
    }

    // ------------------------------------------------------------------------------------------

    private void establishConnection(ChannelFuture future) {
        synchronized (lock) {
            if (future.isSuccess()) {
                if (state.isDisconnected()) {
                    LOG.debug(
                            "Connection established to {} but connection is already closed.", node);
                    future.channel().close();
                    return;
                }
                LOG.debug("Established connection to server {}.", node);
                channel = future.channel();
                channel.pipeline()
                        .addLast(
                                "handler",
                                new NettyClientHandler(new ResponseCallback(), handshakeListener));
                if (sslContextSupplier != null) {
                    SslHandler sslHandler;
                    try {
                        sslHandler =
                                SslContextFactory.createClientSslHandler(
                                        sslContextSupplier.get(),
                                        channel.alloc(),
                                        node.host(),
                                        node.port(),
                                        endpointIdentificationAlgorithm);
                    } catch (Throwable t) {
                        // Without this the connection stays CONNECTING forever and every request
                        // queues up behind it.
                        LOG.error("Failed to create the TLS handler for server {}.", node, t);
                        close(t);
                        return;
                    }
                    sslHandler.setHandshakeTimeoutMillis(
                            channel.config().getConnectTimeoutMillis());
                    channel.pipeline().addFirst("ssl", sslHandler);
                    channel.pipeline().addFirst("tls-record-check", new TlsRecordCheck());
                }
                // start checking api versions
                switchState(ConnectionState.CHECKING_API_VERSIONS);
                // TODO: set correct client software name and version, used for metrics in server
                ApiVersionsRequest request =
                        new ApiVersionsRequest()
                                .setClientSoftwareName("fluss")
                                .setClientSoftwareVersion("0.1.0");
                doSend(ApiKeys.API_VERSIONS, request, new CompletableFuture<>())
                        .whenComplete(this::handleApiVersionsResponse);
            } else {
                LOG.error("Failed to establish connection to server {}.", node, future.cause());
                close(future.cause());
            }
        }
    }

    /**
     * Check if {@code cause} is a non-retriable authentication failure: a failed TLS handshake or
     * credentials rejected by the server.
     */
    static boolean isAuthenticationFailure(@Nullable Throwable cause) {
        return cause instanceof AuthenticationException
                && !(cause instanceof RetriableAuthenticationException);
    }

    @GuardedBy("lock")
    private CompletableFuture<ApiMessage> doSend(
            ApiKeys apiKey, ApiMessage rawRequest, CompletableFuture<ApiMessage> responseFuture) {
        if (state.isDisconnected()) {
            if (isAuthenticationFailure(closeCause)) {
                responseFuture.completeExceptionally(closeCause);
                return responseFuture;
            }
            Exception exception =
                    new NetworkException(
                            new DisconnectException(
                                    "Cannot send request to server "
                                            + node
                                            + " because it is disconnected."));
            responseFuture.completeExceptionally(exception);
            return responseFuture;
        }
        // version equals highestSupportedVersion might happen when requesting api version check
        // before serverApiVersions is  initialized. We always use the highest version for api
        // version checking.
        short version = apiKey.highestSupportedVersion;
        if (serverApiVersions != null) {
            try {
                version = serverApiVersions.highestAvailableVersion(apiKey);
                validateVersionCompatibility(apiKey, version, rawRequest);
                if (apiKey == ApiKeys.FETCH_LOG) {
                    rawRequest =
                            FetchLogRequestCompat.forVersion((FetchLogRequest) rawRequest, version);
                }
                if (apiKey == ApiKeys.UPDATE_METADATA && version == 0) {
                    rawRequest =
                            UpdateMetadataRequestCompat.toVersion0(
                                    (UpdateMetadataRequest) rawRequest);
                }
            } catch (Throwable t) {
                responseFuture.completeExceptionally(t);
                return responseFuture;
            }
        }

        int requestId = requestCount++;
        InflightRequest inflight = new InflightRequest(apiKey.id, requestId, responseFuture);
        ByteBuf byteBuf = null;
        try {
            byteBuf =
                    MessageCodec.encodeRequest(
                            channel.alloc(), apiKey.id, version, requestId, rawRequest);
            connectionMetrics.updateMetricsBeforeSendRequest(apiKey, rawRequest.totalSize());
        } catch (Throwable t) {
            LOG.error("Failed to encode request for '{}'.", apiKey, t);
            if (byteBuf != null) {
                try {
                    byteBuf.release();
                } catch (Throwable releaseFailure) {
                    if (releaseFailure != t) {
                        t.addSuppressed(releaseFailure);
                    }
                }
            }
            if (t instanceof Error) {
                responseFuture.completeExceptionally(t);
                return responseFuture;
            }
            responseFuture.completeExceptionally(
                    new FlussRuntimeException(
                            String.format("Failed to encode request for '%s'", apiKey), t));
            return responseFuture;
        }

        inflightRequests.put(requestId, inflight);
        channel.writeAndFlush(byteBuf)
                .addListener(
                        (ChannelFutureListener)
                                future -> {
                                    if (!future.isSuccess()) {
                                        connectionMetrics.updateMetricsAfterGetResponse(
                                                apiKey, inflight.requestStartTime, 0);
                                        Throwable cause = future.cause();
                                        if (cause instanceof IOException) {
                                            // when server close the channel, the cause will be
                                            // IOException, if the cause is IOException, we wrap
                                            // it as retryable NetworkException to retry to
                                            // connect
                                            cause = new NetworkException(cause);
                                        }
                                        inflight.responseFuture.completeExceptionally(cause);
                                        inflightRequests.remove(inflight.requestId);
                                    }
                                });
        return inflight.responseFuture;
    }

    @VisibleForTesting
    void validateVersionCompatibility(ApiKeys apiKey, short version, ApiMessage rawRequest) {
        if (apiKey == ApiKeys.CREATE_TABLE
                && version < ApiKeys.CREATE_TABLE.highestSupportedVersion) {
            // Older coordinators silently discard unknown fields in the schema JSON.
            Schema schema = getCreateTableSchema((CreateTableRequest) rawRequest);
            if (schema == null) {
                return;
            }
            if (version < ApiKeys.CREATE_TABLE_INDEXES_MIN_VERSION
                    && !schema.getIndexes().isEmpty()) {
                throw new UnsupportedVersionException(
                        "Creating tables with secondary indexes requires CREATE_TABLE version "
                                + ApiKeys.CREATE_TABLE_INDEXES_MIN_VERSION
                                + " or newer, but server "
                                + node
                                + " negotiated version "
                                + version
                                + '.');
            }
            if (version < ApiKeys.CREATE_TABLE_SEQUENCE_GROUPS_MIN_VERSION
                    && !schema.getSequenceGroups().isEmpty()) {
                throw new UnsupportedVersionException(
                        "Sequence groups require CREATE_TABLE version "
                                + ApiKeys.CREATE_TABLE_SEQUENCE_GROUPS_MIN_VERSION
                                + " or newer, but server "
                                + node
                                + " negotiated version "
                                + version
                                + '.');
            }
        }

        if ((apiKey == ApiKeys.FETCH_LOG
                        && version < ApiKeys.FETCH_LOG_READ_MODE_VERSION
                        && ((FetchLogRequest) rawRequest).hasReadMode())
                || (apiKey == ApiKeys.GET_LATEST_KV_SNAPSHOTS
                        && version < ApiKeys.GET_LATEST_KV_SNAPSHOTS_READ_MODE_VERSION
                        && ((GetLatestKvSnapshotsRequest) rawRequest).hasReadMode())) {
            throw new UnsupportedVersionException(
                    apiKey + " version " + version + " does not support read mode on " + node);
        }

        if (apiKey == ApiKeys.PREFIX_LOOKUP
                && version < BOUNDED_PREFIX_LOOKUP_MIN_VERSION
                && ((PrefixLookupRequest) rawRequest).hasMaxCandidates()) {
            throw new UnsupportedVersionException(
                    "Bounded prefix lookups require PREFIX_LOOKUP version "
                            + BOUNDED_PREFIX_LOOKUP_MIN_VERSION
                            + " or newer, but server "
                            + node
                            + " negotiated version "
                            + version
                            + '.');
        }

        if (apiKey == ApiKeys.PUT_KV
                && version < ApiKeys.PUT_KV_MUTATION_TYPE_VERSION
                && hasKvMutationType((PutKvRequest) rawRequest)) {
            throw new UnsupportedVersionException(
                    "KV records with mutation types require PUT_KV version "
                            + ApiKeys.PUT_KV_MUTATION_TYPE_VERSION
                            + " or newer, but server "
                            + node
                            + " negotiated version "
                            + version
                            + '.');
        }
        if (apiKey == ApiKeys.PUT_KV && version < ApiKeys.ORDERED_KEYS_PUT_KV_MIN_VERSION) {
            PutKvRequest put = (PutKvRequest) rawRequest;
            if (put.hasOrderedKeys() && put.isOrderedKeys()) {
                throw new UnsupportedVersionException(
                        "The server does not support ordered PUT_KV keys.");
            }
        }
        if (apiKey == ApiKeys.LOOKUP && version < ApiKeys.ORDERED_KEYS_LOOKUP_MIN_VERSION) {
            LookupRequest lookup = (LookupRequest) rawRequest;
            if (lookup.hasOrderedKeys() && lookup.isOrderedKeys()) {
                throw new UnsupportedVersionException(
                        "The server does not support ordered LOOKUP keys.");
            }
        }
        if (apiKey == ApiKeys.SCAN_KV && version < 1) {
            ScanKvRequest scan = (ScanKvRequest) rawRequest;
            if (scan.hasBucketScanReq()
                    && (scan.getBucketScanReq().hasStartKey()
                            || scan.getBucketScanReq().hasEndKey()
                            || scan.getBucketScanReq().hasReverse())) {
                throw new UnsupportedVersionException(
                        "Ordered or bounded scans require SCAN_KV version 1 or newer.");
            }
        }
        if (apiKey == ApiKeys.PREFIX_LOOKUP
                && version < ApiKeys.ORDERED_KEYS_PREFIX_LOOKUP_MIN_VERSION) {
            PrefixLookupRequest lookup = (PrefixLookupRequest) rawRequest;
            if (lookup.getBucketsReqsList().stream()
                    .anyMatch(bucket -> bucket.getLookupsCount() > 0)) {
                throw new UnsupportedVersionException(
                        "Ordered or bounded prefix lookups require PREFIX_LOOKUP version 3 or newer.");
            }
        }
        if (apiKey == ApiKeys.PRODUCE_LOG && version < HISTORICAL_PRODUCE_LOG_MIN_VERSION) {
            ProduceLogRequest produceLogRequest = (ProduceLogRequest) rawRequest;
            if (hasHistoricalProduce(produceLogRequest)) {
                throw new UnsupportedVersionException(
                        "Historical partition writes require PRODUCE_LOG version "
                                + HISTORICAL_PRODUCE_LOG_MIN_VERSION
                                + " or newer, but server "
                                + node
                                + " negotiated version "
                                + version
                                + '.');
            }
        }

        if (apiKey == ApiKeys.PUT_KV && version < HISTORICAL_PUT_KV_MIN_VERSION) {
            PutKvRequest putKvRequest = (PutKvRequest) rawRequest;
            if (hasHistoricalPut(putKvRequest)) {
                throw new UnsupportedVersionException(
                        "Historical partition writes require PUT_KV version "
                                + HISTORICAL_PUT_KV_MIN_VERSION
                                + " or newer, but server "
                                + node
                                + " negotiated version "
                                + version
                                + '.');
            }
        }

        if (apiKey == ApiKeys.ALTER_TABLE && version < ALTER_BUCKET_COUNT_MIN_VERSION) {
            AlterTableRequest alterTableRequest = (AlterTableRequest) rawRequest;
            if (alterTableRequest.hasModifyBucketCount()) {
                throw new UnsupportedVersionException(
                        "Modifying the bucket count requires ALTER_TABLE version "
                                + ALTER_BUCKET_COUNT_MIN_VERSION
                                + " or newer, but server "
                                + node
                                + " negotiated version "
                                + version
                                + '.');
            }
        }
    }

    private void handleApiVersionsResponse(ApiMessage response, Throwable cause) {
        if (cause != null) {
            close(cause);
            return;
        }
        if (!(response instanceof ApiVersionsResponse)) {
            close(new IllegalStateException("Unexpected response type " + response.getClass()));
            return;
        }

        ApiVersionsResponse apiVersion = (ApiVersionsResponse) response;
        if (apiVersion.hasServerType()) {
            ServerType serverType = ServerType.fromTypeId(apiVersion.getServerType());
            // bootstrap servers are set to unknown type, because they may coordinator or tablet.
            if (node.serverType() != ServerType.UNKNOWN && serverType != node.serverType()) {
                LOG.warn(
                        "Server type mismatch, expected: {}, actual: {}",
                        node.serverType(),
                        serverType);
                close(
                        new InvalidServerTypeException(
                                "Server type mismatch, expected: "
                                        + node.serverType()
                                        + ", actual: "
                                        + serverType
                                        + ", node: "
                                        + node));
                return;
            }
        }

        synchronized (lock) {
            serverApiVersions =
                    new ServerApiVersions(((ApiVersionsResponse) response).getApiVersionsList());
            // send initial token
            sendInitialToken();
        }
    }

    private void sendInitialToken() {
        try {
            authenticator.initialize(new DefaultAuthenticateContext());
        } catch (Exception e) {
            LOG.error("Failed to initialize authenticator", e);
            close(e);
            return;
        }

        LOG.debug("Begin to authenticate with protocol {}", authenticator.protocol());
        sendAuthenticateRequest(new byte[0], true);
    }

    private void sendAuthenticateRequest(byte[] challenge, boolean initialToken) {
        try {
            if (!authenticator.isCompleted()) {
                byte[] token =
                        initialToken && !authenticator.hasInitialTokenResponse()
                                ? challenge
                                : authenticator.authenticate(challenge);
                if (token != null) {
                    switchState(ConnectionState.AUTHENTICATING);
                    AuthenticateRequest request =
                            new AuthenticateRequest()
                                    .setToken(token)
                                    .setProtocol(authenticator.protocol());
                    doSend(ApiKeys.AUTHENTICATE, request, new CompletableFuture<>())
                            .whenComplete(this::handleAuthenticateResponse);
                    return;
                }
            }

            assert authenticator.isCompleted();
            switchState(ConnectionState.READY);

        } catch (Exception e) {
            LOG.error("Authentication failed when authenticating challenge。", e);
            close(
                    new FlussRuntimeException(
                            "Authentication failed when authenticating challenge", e));
        }
    }

    private void handleAuthenticateResponse(ApiMessage response, Throwable cause) {
        synchronized (lock) {
            if (cause != null) {
                if (cause instanceof RetriableAuthenticationException) {
                    LOG.warn("Authentication failed, retrying {} times", retryAuthCount, cause);
                    channel.eventLoop()
                            .schedule(
                                    this::sendInitialToken,
                                    backoff.backoff(retryAuthCount++),
                                    TimeUnit.MILLISECONDS);
                } else {
                    close(cause);
                }
                return;
            }
            if (!(response instanceof AuthenticateResponse)) {
                close(new IllegalStateException("Unexpected response type " + response.getClass()));
                return;
            }

            AuthenticateResponse authenticateResponse = (AuthenticateResponse) response;
            if (authenticateResponse.hasChallenge()) {
                sendAuthenticateRequest(((AuthenticateResponse) response).getChallenge(), false);
            } else if (authenticator.isCompleted()) {
                switchState(ConnectionState.READY);
            } else {
                close(
                        new IllegalStateException(
                                "client authenticator is not completed while server generate no challenge."));
            }
        }
    }

    private void switchState(ConnectionState targetState) {
        if (state != ConnectionState.DISCONNECTED) {
            LOG.debug("switch state form {} to {}", state, targetState);
            state = targetState;
        }
        if (targetState == ConnectionState.READY) {
            // process pending requests
            PendingRequest pending;
            while ((pending = pendingRequests.pollFirst()) != null) {
                ApiMessage request = pending.request.getAndSet(null);
                if (request != null && !pending.isDone()) {
                    doSend(pending.apiKey, request, pending);
                }
            }
        }
    }

    // ------------------------------------------------------------------------------------------
    // Internal Classes
    // ------------------------------------------------------------------------------------------

    /**
     * The states of a server connection.
     * <li>CONNECTING: connection is under progress.
     * <li>CHECKING_API_VERSIONS: connection has been established and api versions check is in
     *     progress. Failure of this check will cause connection to close.
     * <li>READY: connection is ready to send requests.
     * <li>DISCONNECTED: connection is failed to establish.
     */
    @VisibleForTesting
    enum ConnectionState {
        CONNECTING,
        CHECKING_API_VERSIONS,
        AUTHENTICATING,
        READY,
        DISCONNECTED;

        public boolean isDisconnected() {
            return this == DISCONNECTED;
        }

        public boolean isReady() {
            return this == READY;
        }
    }

    /** A pending request that is waiting for the connection to be ready. */
    private static final class PendingRequest extends CompletableFuture<ApiMessage> {
        final ApiKeys apiKey;
        final AtomicReference<ApiMessage> request;

        PendingRequest(ApiKeys apiKey, ApiMessage request) {
            this.apiKey = apiKey;
            this.request = new AtomicReference<>(request);
        }

        // Drop queued payloads before completing the future. A dependent callback may
        // immediately reuse the sender's budget, regardless of callback registration order.
        @Override
        public boolean complete(ApiMessage response) {
            request.set(null);
            return super.complete(response);
        }

        @Override
        public boolean completeExceptionally(Throwable failure) {
            request.set(null);
            return super.completeExceptionally(failure);
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            request.set(null);
            return super.cancel(mayInterruptIfRunning);
        }
    }

    /** A request has been sent to server but waiting for response. */
    private static class InflightRequest {
        final short apiKey;
        final int requestId;
        final long requestStartTime;
        final CompletableFuture<ApiMessage> responseFuture;

        InflightRequest(short apiKey, int requestId, CompletableFuture<ApiMessage> responseFuture) {
            this.apiKey = apiKey;
            this.requestId = requestId;
            this.responseFuture = responseFuture;
            this.requestStartTime = System.currentTimeMillis();
        }
    }

    private class DefaultAuthenticateContext implements ClientAuthenticator.AuthenticateContext {
        @Override
        public String ipAddress() {
            return ((InetSocketAddress) channel.remoteAddress()).getAddress().getHostAddress();
        }
    }

    @VisibleForTesting
    ConnectionState getConnectionState() {
        return state;
    }

    @VisibleForTesting
    Channel channel() {
        synchronized (lock) {
            return channel;
        }
    }

    @VisibleForTesting
    int numInflightRequests() {
        return inflightRequests.size();
    }

    /**
     * Detects a TLS client connected to a plaintext listener.
     *
     * <p>The plaintext server answers with a {@code SERVER_FAILURE} frame. The {@link SslHandler}
     * reads its first bytes as the start of an incomplete TLS record and waits for more data. The
     * handshake fails only when the server closes the connection, and then as a retriable error.
     *
     * <p>This handler checks the first byte from the server. If it cannot start a TLS record, the
     * handler fires a failed {@link SslHandshakeCompletionEvent}, which {@link NettyClientHandler}
     * reports as a non-retriable error, and closes the connection. It removes itself after the
     * first byte.
     */
    private static final class TlsRecordCheck extends ChannelInboundHandlerAdapter {

        /** TLS record content types: change_cipher_spec, alert, handshake, data, heartbeat. */
        private static final int MIN_TLS_CONTENT_TYPE = 20;

        private static final int MAX_TLS_CONTENT_TYPE = 24;

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            ByteBuf buf = (ByteBuf) msg;
            if (!buf.isReadable()) {
                ctx.fireChannelRead(msg);
                return;
            }
            ctx.pipeline().remove(this);
            int contentType = buf.getUnsignedByte(buf.readerIndex());
            if (contentType >= MIN_TLS_CONTENT_TYPE && contentType <= MAX_TLS_CONTENT_TYPE) {
                ctx.fireChannelRead(msg);
                return;
            }
            buf.release();
            ctx.fireUserEventTriggered(
                    new SslHandshakeCompletionEvent(
                            new NotSslRecordException(
                                    "The server sent data that is not TLS. Check that its "
                                            + "listener is listed in 'security.ssl.enabled."
                                            + "listeners'.")));
            ctx.close();
        }
    }
}
