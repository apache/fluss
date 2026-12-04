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

package org.apache.fluss.rpc.netty.server;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.cluster.ServerReconfigurable;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.rpc.RpcGateway;
import org.apache.fluss.rpc.RpcGatewayService;
import org.apache.fluss.rpc.RpcServer;
import org.apache.fluss.rpc.netty.NettyMetrics;
import org.apache.fluss.rpc.netty.NettyUtils;
import org.apache.fluss.rpc.protocol.NetworkProtocolPlugin;
import org.apache.fluss.rpc.protocol.RequestType;
import org.apache.fluss.shaded.netty4.io.netty.bootstrap.ServerBootstrap;
import org.apache.fluss.shaded.netty4.io.netty.buffer.PooledByteBufAllocator;
import org.apache.fluss.shaded.netty4.io.netty.channel.AdaptiveRecvByteBufAllocator;
import org.apache.fluss.shaded.netty4.io.netty.channel.Channel;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelHandler;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelOption;
import org.apache.fluss.shaded.netty4.io.netty.channel.EventLoopGroup;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.apache.fluss.rpc.netty.NettyUtils.shutdownGroup;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Netty based {@link RpcServer} implementation. The RPC server starts a handler to receive RPC
 * invocations from a {@link RpcGateway}.
 *
 * <p>A separate internal listener receives its own configured network threads, request processors
 * and queue capacity. All other listeners share the external resources. With a single listener,
 * internal and external requests share one resource group.
 */
public final class NettyServer implements RpcServer {

    private static final long MIN_REQUEST_BUDGET_BYTES = 128L * 1024 * 1024;

    private static final Logger LOG = LoggerFactory.getLogger(NettyServer.class);

    private final Configuration conf;
    private final Collection<Endpoint> endpoints;
    private final ServerRpcResources externalResources;
    private final ServerRpcResources internalResources;
    private final List<ServerRpcResources> resources;
    private final String internalListenerName;
    private final MetricGroup serverMetricGroup;
    private final RequestsMetrics requestsMetrics;
    private final List<NetworkProtocolPlugin> protocols;
    private final List<Channel> bindChannels;
    private final List<Endpoint> bindEndpoints;
    private final RequestHandler<?>[] requestHandlers;

    private EventLoopGroup acceptorGroup;

    private CompletableFuture<Void> terminationFuture;

    private volatile boolean isRunning;

    public NettyServer(
            Configuration conf,
            Collection<Endpoint> endpoints,
            RpcGatewayService service,
            MetricGroup serverMetricGroup,
            RequestsMetrics requestsMetrics) {
        this(
                conf,
                endpoints,
                service,
                serverMetricGroup,
                requestsMetrics,
                loadProtocols(conf, service.providerType(), endpoints));
    }

    @VisibleForTesting
    NettyServer(
            Configuration conf,
            Collection<Endpoint> endpoints,
            RpcGatewayService service,
            MetricGroup serverMetricGroup,
            RequestsMetrics requestsMetrics,
            List<NetworkProtocolPlugin> protocols) {
        this.conf = checkNotNull(conf, "conf");
        this.serverMetricGroup = checkNotNull(serverMetricGroup, "serverMetricGroup");
        this.requestsMetrics = checkNotNull(requestsMetrics, "requestsMetrics");
        this.endpoints = checkNotNull(endpoints, "endpoints");
        this.protocols = protocols;

        this.requestHandlers = RequestProcessorPool.createRequestHandlers(protocols, service);
        if (requestHandlers[RequestType.KAFKA.id] != null) {
            requestsMetrics.registerKafkaRequestMetrics();
        }
        this.internalListenerName = conf.get(ConfigOptions.INTERNAL_LISTENER_NAME);
        this.externalResources =
                new ServerRpcResources(conf, service, requestHandlers, requestsMetrics, 0, "");
        this.resources = new ArrayList<>();
        resources.add(externalResources);
        boolean hasInternalListener =
                endpoints.stream()
                        .anyMatch(
                                endpoint ->
                                        internalListenerName.equals(endpoint.getListenerName()));
        boolean hasExternalListener =
                endpoints.stream()
                        .anyMatch(
                                endpoint ->
                                        !internalListenerName.equals(endpoint.getListenerName()));
        if (hasInternalListener && hasExternalListener) {
            this.internalResources =
                    new ServerRpcResources(
                            conf,
                            service,
                            requestHandlers,
                            requestsMetrics,
                            conf.getInt(ConfigOptions.NETTY_SERVER_NUM_WORKER_THREADS),
                            "-internal");
            resources.add(internalResources);
        } else {
            this.internalResources = externalResources;
        }
        if (service.providerType() == ServerType.TABLET_SERVER) {
            configureConnectionScheduling();
        }
        requestsMetrics.gauge(
                MetricNames.REQUEST_QUEUE_SIZE,
                () -> resources.stream().mapToInt(ServerRpcResources::requestsCount).sum());
        this.bindChannels = new CopyOnWriteArrayList<>();
        this.bindEndpoints = new CopyOnWriteArrayList<>();
    }

    @Override
    public synchronized void start() throws IOException {
        checkState(bindChannels.isEmpty(), "Netty server has already been initialized.");
        checkState(terminationFuture == null, "Netty server has already been closed.");
        int numNetworkThreads = conf.getInt(ConfigOptions.NETTY_SERVER_NUM_NETWORK_THREADS);
        int numWorkerThreads = conf.getInt(ConfigOptions.NETTY_SERVER_NUM_WORKER_THREADS);
        LOG.info(
                "Starting Netty server on endpoints {} with {} resource groups, each with {} network threads and {} worker threads.",
                endpoints,
                resources.size(),
                numNetworkThreads,
                numWorkerThreads);

        final long start = System.nanoTime();

        this.acceptorGroup =
                NettyUtils.newEventLoopGroup(
                        1, // always use single thread for acceptor
                        "fluss-netty-server-acceptor");
        PooledByteBufAllocator pooledBufAllocator = PooledByteBufAllocator.DEFAULT;

        try {
            for (ServerRpcResources resource : resources) {
                resource.start();
            }

            Map<String, NetworkProtocolPlugin> protocols = getProtocolsByListenerName();
            for (Endpoint endpoint : endpoints) {
                NetworkProtocolPlugin protocol = protocols.get(endpoint.getListenerName());
                startEndpoint(endpoint, protocol);
            }
        } catch (IOException | RuntimeException e) {
            closeAsync().join();
            throw e;
        }

        final long duration = (System.nanoTime() - start) / 1_000_000;
        LOG.info(
                "Successfully start Netty server (took {} ms). Listening on endpoints {}.",
                duration,
                bindEndpoints);
        isRunning = true;
        NettyMetrics.registerNettyMetrics(serverMetricGroup, pooledBufAllocator);
    }

    @Override
    public List<Endpoint> getBindEndpoints() {
        checkState(isRunning, "Netty server has not been started yet.");
        return bindEndpoints;
    }

    private void configureConnectionScheduling() {
        long budgetBytes =
                Math.max(
                        MIN_REQUEST_BUDGET_BYTES,
                        conf.get(ConfigOptions.NETTY_SERVER_MAX_REQUEST_SIZE).getBytes());
        ConnectionHeadScheduler scheduler = new ConnectionHeadScheduler();
        Map<String, NetworkProtocolPlugin> byListener = getProtocolsByListenerName();
        for (ServerRpcResources group : resources) {
            boolean nativeOnly =
                    endpoints.stream()
                            .filter(endpoint -> resourcesFor(endpoint) == group)
                            .allMatch(
                                    endpoint ->
                                            byListener.get(endpoint.getListenerName())
                                                    instanceof FlussProtocolPlugin);
            if (nativeOnly) {
                ConnectionHeadScheduler.WorkerGroup workers =
                        new ConnectionHeadScheduler.WorkerGroup(budgetBytes);
                for (RequestChannel channel : group.requestChannels()) {
                    channel.scheduleConnectionHeads(scheduler, workers);
                }
            }
        }
    }

    private ServerRpcResources resourcesFor(Endpoint endpoint) {
        return internalListenerName.equals(endpoint.getListenerName())
                ? internalResources
                : externalResources;
    }

    private void startEndpoint(Endpoint endpoint, NetworkProtocolPlugin protocol)
            throws IOException {
        ServerBootstrap bootstrap = new ServerBootstrap();
        ServerRpcResources resource = resourcesFor(endpoint);
        EventLoopGroup selectorGroup = resource.selectorGroup();

        bootstrap.childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT);
        bootstrap.group(acceptorGroup, selectorGroup);
        bootstrap.childOption(ChannelOption.TCP_NODELAY, true);
        bootstrap.childOption(
                ChannelOption.RCVBUF_ALLOCATOR,
                new AdaptiveRecvByteBufAllocator(1024, 16 * 1024, 1024 * 1024));
        bootstrap.channel(NettyUtils.getServerSocketChannelClass(selectorGroup));

        // child channel pipeline for accepted connections
        final ChannelHandler channelHandler;
        final String protocolName = protocol.name();
        channelHandler =
                protocol.createChannelHandler(
                        resource.requestChannels(), endpoint.getListenerName(), requestsMetrics);
        bootstrap.childHandler(channelHandler);

        // --------------------------------------------------------------------
        // Start Server
        // --------------------------------------------------------------------
        String hostname = endpoint.getHost();
        int port = endpoint.getPort();
        LOG.debug("Trying to start Netty server on address: {} and port {}", hostname, port);

        try {
            bootstrap.localAddress(hostname, port);
            Channel bindChannel = bootstrap.bind().syncUninterruptibly().channel();
            if (bindChannel == null) {
                throw new BindException(
                        String.format(
                                "Could not start Netty server on address: %s and port %s ",
                                hostname, port));
            }
            InetSocketAddress bindAddress = (InetSocketAddress) bindChannel.localAddress();
            Endpoint bindEndpoint =
                    new Endpoint(
                            bindAddress.getAddress().getHostAddress(),
                            bindAddress.getPort(),
                            endpoint.getListenerName());
            bindEndpoints.add(bindEndpoint);
            LOG.info(
                    "Listening on address {} and port {} for {} protocol",
                    bindEndpoint.getHost(),
                    bindEndpoint.getPort(),
                    protocolName);
            bindChannels.add(bindChannel);
        } catch (Exception e) {
            // syncUninterruptibly() throws checked exceptions via Unsafe
            // continue if the exception is due to the port being in use, fail early
            throw new IOException("Failed to start Netty server on endpoint " + endpoint, e);
        }
    }

    private Map<String, NetworkProtocolPlugin> getProtocolsByListenerName() {
        Map<String, NetworkProtocolPlugin> protocolsByListenerName = new HashMap<>();
        for (NetworkProtocolPlugin protocol : protocols) {
            for (String listenerName : protocol.listenerNames()) {
                checkState(
                        !protocolsByListenerName.containsKey(listenerName),
                        "Multiple network protocols are bound to the same listener name %s",
                        listenerName);
                protocolsByListenerName.put(listenerName, protocol);
            }
        }
        return protocolsByListenerName;
    }

    private static List<NetworkProtocolPlugin> loadProtocols(
            Configuration conf, ServerType serverType, Collection<Endpoint> endpoints) {
        List<String> listeners =
                endpoints.stream().map(Endpoint::getListenerName).collect(Collectors.toList());
        List<NetworkProtocolPlugin> protocolPlugins = new ArrayList<>();
        if (conf.get(ConfigOptions.KAFKA_ENABLED)) {
            NetworkProtocolPlugin kafkaPlugin =
                    loadProtocolPlugin(NetworkProtocolPlugin.KAFKA_PROTOCOL_NAME);
            kafkaPlugin.setup(conf);
            List<String> kafkaListenerNames = kafkaPlugin.listenerNames();
            boolean hasKafkaEndpoint =
                    endpoints.stream()
                            .anyMatch(
                                    endpoint ->
                                            kafkaListenerNames.contains(
                                                    endpoint.getListenerName()));
            if (hasKafkaEndpoint) {
                listeners.removeAll(kafkaListenerNames);
                protocolPlugins.add(kafkaPlugin);
            }
        }

        // Add the Fluss protocol plugin in the end to allow other protocol
        // pick their listener names first
        NetworkProtocolPlugin flussPlugin = new FlussProtocolPlugin(serverType, listeners);
        flussPlugin.setup(conf);
        protocolPlugins.add(flussPlugin);
        return protocolPlugins;
    }

    private static NetworkProtocolPlugin loadProtocolPlugin(String protocolName) {
        LOG.info("Loading {} protocol plugin", protocolName);

        Map<String, NetworkProtocolPlugin> protocols = new HashMap<>();
        Consumer<NetworkProtocolPlugin> loadProtocol =
                (protocol) -> {
                    checkState(
                            !protocols.containsKey(protocol.name()),
                            "NetworkProtocolPlugin with protocol name {} has multiple implementations",
                            protocol.name());
                    protocols.put(protocol.name(), protocol);
                };
        ServiceLoader.load(
                        NetworkProtocolPlugin.class, NetworkProtocolPlugin.class.getClassLoader())
                .iterator()
                .forEachRemaining(loadProtocol);

        if (protocols.containsKey(protocolName)) {
            LOG.info("Protocol plugin {} loaded successfully", protocolName);
            return protocols.get(protocolName);
        }

        throw new IllegalStateException(
                String.format(
                        "Protocol plugin %s not found, existing protocol plugins: %s",
                        protocolName, protocols.keySet()));
    }

    @Override
    public List<ServerReconfigurable> getServerReconfigurables() {
        return protocols.stream()
                .filter(protocol -> protocol instanceof ServerReconfigurable)
                .map(protocol -> (ServerReconfigurable) protocol)
                .collect(Collectors.toList());
    }

    @Override
    public ScheduledExecutorService getScheduledExecutor() {
        checkState(isRunning, "Netty server has not been started yet.");
        return externalResources.selectorGroup();
    }

    @Override
    public synchronized CompletableFuture<Void> closeAsync() {
        if (terminationFuture != null) {
            return terminationFuture;
        }

        isRunning = false;

        CompletableFuture<Void> listenersClosed =
                FutureUtils.completeAll(
                        bindChannels.stream()
                                .map(NettyUtils::shutdownChannel)
                                .collect(Collectors.toList()));
        CompletableFuture<Void> resourcesClosed =
                FutureUtils.composeAfterwards(
                        listenersClosed,
                        () -> {
                            List<CompletableFuture<Void>> futures = new ArrayList<>();
                            futures.add(shutdownGroup(acceptorGroup));
                            resources.forEach(resource -> futures.add(resource.closeAsync()));
                            return FutureUtils.completeAll(futures);
                        });
        // Handlers are shared by both resource groups and outlive all request processors. The
        // protocols are closed last, as they may own the TLS key material of the listeners.
        List<AutoCloseable> closeables = new ArrayList<>(Arrays.asList(requestHandlers));
        closeables.addAll(protocols);
        terminationFuture =
                FutureUtils.runAfterwards(resourcesClosed, () -> IOUtils.closeAll(closeables));
        return terminationFuture;
    }
}
