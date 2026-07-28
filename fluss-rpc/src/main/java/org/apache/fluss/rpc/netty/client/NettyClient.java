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
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.metrics.ClientMetricGroup;
import org.apache.fluss.rpc.netty.NettyMetrics;
import org.apache.fluss.rpc.netty.NettyUtils;
import org.apache.fluss.rpc.netty.ssl.SslConfig;
import org.apache.fluss.rpc.netty.ssl.SslContextProvider;
import org.apache.fluss.rpc.netty.ssl.SslHandshakeListener;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.security.auth.AuthenticationFactory;
import org.apache.fluss.security.auth.ClientAuthenticator;
import org.apache.fluss.shaded.netty4.io.netty.bootstrap.Bootstrap;
import org.apache.fluss.shaded.netty4.io.netty.buffer.PooledByteBufAllocator;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelOption;
import org.apache.fluss.shaded.netty4.io.netty.channel.EventLoopGroup;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * A network client for asynchronous request/response network i/o. This is an internal class used to
 * implement the user-facing reader and writer.
 */
@ThreadSafe
public final class NettyClient implements RpcClient {

    private static final Logger LOG = LoggerFactory.getLogger(NettyClient.class);

    /**
     * How long a connection that closed with an authentication failure stays in place before the
     * next request reconnects.
     */
    // TODO: replace the fixed hold with a reconnect backoff.
    private static final long AUTHENTICATION_FAILURE_BACKOFF_MS = 1000L;

    /** Netty's Bootstrap. */
    private final Bootstrap bootstrap;

    /** Netty's event group. */
    private final EventLoopGroup eventGroup;

    /**
     * Managed connections to Netty servers. Connections are identified by server uid, host and
     * port.
     */
    private final Map<ConnectionKey, ServerConnection> connections;

    /** Metric groups for client. */
    private final ClientMetricGroup clientMetricGroup;

    private final Supplier<ClientAuthenticator> authenticatorSupplier;

    /**
     * Shared by every connection of this client; {@code null} when {@code
     * client.security.ssl.enabled} is false.
     */
    @Nullable private final SslContextProvider sslContextProvider;

    @Nullable private final SslHandshakeListener handshakeListener;

    @Nullable private final String endpointIdentificationAlgorithm;

    private volatile boolean isClosed = false;

    public NettyClient(Configuration conf, ClientMetricGroup clientMetricGroup) {
        this.connections = new ConcurrentHashMap<>();
        this.clientMetricGroup = clientMetricGroup;
        this.authenticatorSupplier = AuthenticationFactory.loadClientAuthenticatorSupplier(conf);
        int numNetworkThreads = conf.getInt(ConfigOptions.NETTY_CLIENT_NUM_NETWORK_THREADS);
        int connectTimeoutMs = (int) conf.get(ConfigOptions.CLIENT_CONNECT_TIMEOUT).toMillis();
        int connectionMaxIdle =
                (int) conf.get(ConfigOptions.NETTY_CONNECTION_MAX_IDLE_TIME).getSeconds();
        boolean preferHeap =
                conf.getBoolean(ConfigOptions.NETTY_CLIENT_ALLOCATOR_HEAP_BUFFER_FIRST);
        SslConfig sslConfig = SslConfig.fromClientConfig(conf).orElse(null);
        this.sslContextProvider =
                sslConfig == null ? null : SslContextProvider.forClient(sslConfig);
        try {
            this.handshakeListener =
                    sslContextProvider == null
                            ? null
                            : new SslHandshakeListener(
                                    sslContextProvider::onHandshakeFailure,
                                    clientMetricGroup.addGroup("tls"));
            this.endpointIdentificationAlgorithm =
                    sslConfig == null ? null : sslConfig.endpointIdentificationAlgorithm();

            // build bootstrap
            this.eventGroup = NettyUtils.newEventLoopGroup(numNetworkThreads, "fluss-netty-client");
            PooledByteBufAllocator allocator = PooledByteBufAllocator.DEFAULT;
            this.bootstrap =
                    new Bootstrap()
                            .group(eventGroup)
                            .channel(NettyUtils.getClientSocketChannelClass(eventGroup))
                            .option(ChannelOption.ALLOCATOR, allocator)
                            .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectTimeoutMs)
                            .option(ChannelOption.TCP_NODELAY, true)
                            .option(ChannelOption.SO_KEEPALIVE, true)
                            .handler(new ClientChannelInitializer(connectionMaxIdle, preferHeap));
            NettyMetrics.registerNettyMetrics(clientMetricGroup, allocator);
        } catch (Throwable t) {
            if (sslContextProvider != null) {
                sslContextProvider.close();
            }
            throw t;
        }
    }

    /**
     * Begin connecting to the given node, return true if we are already connected and ready to send
     * to that node.
     *
     * @param node The server node to check
     * @return True if we are ready to send to the given node.
     */
    @Override
    public boolean connect(ServerNode node) {
        checkArgument(!isClosed, "Netty client is closed.");
        return getOrCreateConnection(node).isReady();
    }

    /**
     * Disconnects the connection to the given server endpoint, if there is one. Any
     * inflight/pending requests for this connection will receive disconnections.
     *
     * @param node The server node to disconnect
     * @return A future completed after logical disconnection and request notification; physical
     *     channel closure and resource cleanup may finish later
     */
    @Override
    public CompletableFuture<Void> disconnect(ServerNode node) {
        LOG.debug("Disconnecting from server {}.", node);
        checkArgument(!isClosed, "Netty client is closed.");

        ServerConnection connection = connections.remove(ConnectionKey.from(node));

        if (connection == null) {
            return FutureUtils.completedVoidFuture();
        }

        return connection.close();
    }

    /**
     * Disconnects all connections associated with the given logical server uid. Any
     * inflight/pending requests for these connections will receive disconnections.
     *
     * @param serverUid The uid of the server node
     * @return A future completed after logical disconnection and request notification for the
     *     matching connections; physical channel closure and resource cleanup may finish later
     */
    @Override
    public CompletableFuture<Void> disconnect(String serverUid) {
        LOG.debug("Disconnecting from server {}.", serverUid);
        checkArgument(!isClosed, "Netty client is closed.");

        List<CompletableFuture<Void>> shutdownFutures = new ArrayList<>();

        for (Map.Entry<ConnectionKey, ServerConnection> entry : connections.entrySet()) {
            if (entry.getKey().belongsTo(serverUid)
                    && connections.remove(entry.getKey(), entry.getValue())) {
                shutdownFutures.add(entry.getValue().close());
            }
        }

        if (shutdownFutures.isEmpty()) {
            return FutureUtils.completedVoidFuture();
        }

        return CompletableFuture.allOf(shutdownFutures.toArray(new CompletableFuture<?>[0]));
    }

    /**
     * Check if we are currently ready to send another request to the given server endpoint but
     * don't attempt to connect if we aren't.
     *
     * @param node The server node to check
     * @return true if the connection to the node is ready
     */
    @Override
    public boolean isReady(ServerNode node) {
        checkArgument(!isClosed, "Netty client is closed.");

        ServerConnection connection = connections.get(ConnectionKey.from(node));

        return connection != null && connection.isReady();
    }

    @Override
    public Optional<Short> negotiatedMaxApiVersion(ServerNode node, ApiKeys apiKey) {
        checkArgument(!isClosed, "Netty client is closed.");
        ServerConnection connection = connections.get(ConnectionKey.from(node));
        if (connection == null) {
            return Optional.empty();
        }
        return connection.negotiatedMaxVersion(apiKey);
    }

    /** Send an RPC request to the given server and return a future for the response. */
    @Override
    public CompletableFuture<ApiMessage> sendRequest(
            ServerNode node, ApiKeys apiKey, ApiMessage request) {
        checkArgument(!isClosed, "Netty client is closed.");
        return getOrCreateConnection(node).send(apiKey, request);
    }

    @Override
    public void close() throws Exception {
        try {
            isClosed = true;
            final List<CompletableFuture<Void>> shutdownFutures = new ArrayList<>();
            for (Map.Entry<ConnectionKey, ServerConnection> conn : connections.entrySet()) {
                if (connections.remove(conn.getKey(), conn.getValue())) {
                    shutdownFutures.add(conn.getValue().close());
                }
            }
            try {
                CompletableFuture.allOf(shutdownFutures.toArray(new CompletableFuture<?>[0]))
                        .get(10, TimeUnit.SECONDS);
            } finally {
                // Shut down the event loop only after the connections are closed, as it
                // terminates without a quiet period. It is shut down even if closing a
                // connection failed or timed out.
                try {
                    NettyUtils.shutdownGroup(eventGroup).get(10, TimeUnit.SECONDS);
                } finally {
                    if (sslContextProvider != null) {
                        sslContextProvider.close();
                    }
                }
            }
            LOG.info("Netty client was shutdown successfully.");
        } catch (Exception e) {
            LOG.warn("Netty client shutdown failed: ", e);
        }
    }

    @VisibleForTesting
    ServerConnection getOrCreateConnection(ServerNode node) {
        ConnectionKey connectionKey = ConnectionKey.from(node);
        ServerConnection connection =
                connections.computeIfAbsent(
                        connectionKey,
                        ignored -> {
                            LOG.debug("Creating connection to server {}.", node);
                            return new ServerConnection(
                                    bootstrap,
                                    node,
                                    clientMetricGroup,
                                    authenticatorSupplier.get(),
                                    sslContextProvider,
                                    handshakeListener,
                                    endpointIdentificationAlgorithm,
                                    // A synchronous failure must not update this map recursively.
                                    (con, cause) -> {
                                        Runnable remove =
                                                () -> connections.remove(connectionKey, con);
                                        if (ServerConnection.isAuthenticationFailure(cause)) {
                                            // Keep the closed connection for a while so that
                                            // requests fail at once with its cause instead of
                                            // reconnecting and repeating the TLS handshake and
                                            // the failing authentication on every request.
                                            eventGroup.schedule(
                                                    remove,
                                                    AUTHENTICATION_FAILURE_BACKOFF_MS,
                                                    TimeUnit.MILLISECONDS);
                                        } else {
                                            eventGroup.execute(remove);
                                        }
                                    });
                        });
        // close() may have run before the connection was added and missed it. Its event loop is
        // then terminated, so the connection would never connect and its requests would never
        // complete. Close it here, so they fail instead. isClosed is volatile: either this check
        // sees the client closed, or close() sees the connection.
        if (isClosed) {
            connections.remove(connectionKey, connection);
            connection.close();
        }
        return connection;
    }

    @VisibleForTesting
    Collection<ServerConnection> connections() {
        return connections.values();
    }

    /**
     * Identifies a physical connection by server UID, host, and port.
     *
     * <p>Multiple endpoints for the same logical server may coexist. ServerNode does not provide an
     * epoch or version, so the transport cannot determine which endpoint is newer when callers hold
     * different metadata snapshots.
     *
     * <p>Replacing an existing connection whenever another endpoint is requested could disrupt
     * in-flight requests and cause repeated connection replacement.
     *
     * <p>When enabled, {@code netty.connection.max-idle-time} (10 minutes by default) closes idle
     * connections, and the close callback removes their cached entries. During rolling upgrades,
     * old and new endpoints may temporarily occupy separate connections.
     */
    private static final class ConnectionKey {

        private final String serverUid;
        private final String host;
        private final int port;

        private ConnectionKey(String serverUid, String host, int port) {
            this.serverUid = serverUid;
            this.host = host;
            this.port = port;
        }

        private static ConnectionKey from(ServerNode node) {
            return new ConnectionKey(node.uid(), node.host(), node.port());
        }

        private boolean belongsTo(String serverUid) {
            return this.serverUid.equals(serverUid);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }

            if (!(o instanceof ConnectionKey)) {
                return false;
            }

            ConnectionKey that = (ConnectionKey) o;
            return port == that.port && serverUid.equals(that.serverUid) && host.equals(that.host);
        }

        @Override
        public int hashCode() {
            int result = serverUid.hashCode();
            result = 31 * result + host.hashCode();
            result = 31 * result + port;
            return result;
        }
    }

    @VisibleForTesting
    Bootstrap bootstrap() {
        return bootstrap;
    }
}
