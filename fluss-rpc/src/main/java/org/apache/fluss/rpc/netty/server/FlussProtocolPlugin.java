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

import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.cluster.ServerReconfigurable;
import org.apache.fluss.exception.ConfigException;
import org.apache.fluss.exception.IllegalConfigurationException;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.rpc.RpcGatewayService;
import org.apache.fluss.rpc.netty.ssl.SslConfig;
import org.apache.fluss.rpc.netty.ssl.SslContextProvider;
import org.apache.fluss.rpc.netty.ssl.SslHandshakeListener;
import org.apache.fluss.rpc.protocol.ApiManager;
import org.apache.fluss.rpc.protocol.NetworkProtocolPlugin;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.security.auth.AuthenticationFactory;
import org.apache.fluss.security.auth.PlainTextAuthenticationPlugin;
import org.apache.fluss.security.auth.ServerAuthenticator;
import org.apache.fluss.security.auth.sasl.plain.PlainSaslProxyAuthorization;
import org.apache.fluss.security.auth.sasl.plain.PlainSaslServerConfigManager;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelHandler;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/** Build-in protocol plugin for Fluss. */
public class FlussProtocolPlugin implements NetworkProtocolPlugin, ServerReconfigurable {

    private final ApiManager apiManager;
    private final List<String> listeners;
    private Configuration conf;
    private PlainSaslServerConfigManager plainSaslServerConfigManager;
    private Map<String, Supplier<ServerAuthenticator>> authenticatorSuppliers;
    @Nullable private SslConfig sslConfig;

    /** Shared by every TLS listener; {@code null} when no listener enables TLS. */
    @Nullable private SslContextProvider sslContextProvider;

    public FlussProtocolPlugin(ServerType serverType, List<String> listeners) {
        this.apiManager = new ApiManager(serverType);
        this.listeners = listeners;
    }

    @Override
    public String name() {
        return FLUSS_PROTOCOL_NAME;
    }

    @Override
    public void setup(Configuration conf) {
        // Fail fast on invalid proxy grants before accepting connections. Authenticators resolve
        // the per-listener policy from the configuration when initialized, like the JAAS config.
        PlainSaslProxyAuthorization.loadForListeners(conf, listeners);
        this.plainSaslServerConfigManager = new PlainSaslServerConfigManager(conf);
        this.conf = plainSaslServerConfigManager.getConfiguration();
        this.authenticatorSuppliers =
                AuthenticationFactory.loadServerAuthenticatorSuppliers(this.conf);
        // Built once here so that invalid TLS settings fail the server at startup rather than
        // every accepted connection later.
        this.sslConfig = SslConfig.fromServerConfig(conf).orElse(null);
        if (sslConfig != null) {
            checkTlsListenersExist(sslConfig.enabledListeners());
        }
        checkInternalListenerMatchesClientTls();
        checkInternalListenerMatchesClientProtocol();
        this.sslContextProvider =
                sslConfig == null
                        ? null
                        : SslContextProvider.forServer(
                                sslConfig,
                                context ->
                                        InternalListenerConfigValidator.checkOwnCertificate(
                                                this.conf,
                                                sslConfig,
                                                context,
                                                authenticatorSuppliers));
    }

    @Override
    public List<String> listenerNames() {
        return listeners;
    }

    @Override
    public ChannelHandler createChannelHandler(
            RequestChannel[] requestChannels,
            String listenerName,
            RequestsMetrics requestsMetrics) {
        SslContextProvider provider = isTlsListener(listenerName) ? sslContextProvider : null;
        SslHandshakeListener handshakeListener = null;
        if (provider != null) {
            MetricGroup tlsMetricGroup =
                    requestsMetrics
                            .serverMetricGroup()
                            .addGroup("tls")
                            .addGroup("listener", listenerName);
            tlsMetricGroup.gauge(
                    MetricNames.TLS_CERTIFICATE_DAYS_TO_EXPIRY, provider::certificateDaysToExpiry);
            handshakeListener =
                    new SslHandshakeListener(provider::onHandshakeFailure, tlsMetricGroup);
        }
        return new ServerChannelInitializer(
                requestChannels,
                apiManager,
                listenerName,
                listenerName.equals(conf.get(ConfigOptions.INTERNAL_LISTENER_NAME)),
                requestsMetrics,
                conf.get(ConfigOptions.NETTY_CONNECTION_MAX_IDLE_TIME).getSeconds(),
                (int) conf.get(ConfigOptions.NETTY_SERVER_MAX_REQUEST_SIZE).getBytes(),
                Optional.ofNullable(authenticatorSuppliers.get(listenerName))
                        .orElse(PlainTextAuthenticationPlugin.PlainTextServerAuthenticator::new),
                provider,
                handshakeListener,
                sslConfig != null && sslConfig.requiresClientAuth(listenerName));
    }

    @Override
    public void close() {
        if (sslContextProvider != null) {
            sslContextProvider.close();
        }
    }

    @Override
    public RequestHandler<?> createRequestHandler(RpcGatewayService service) {
        return new FlussRequestHandler(service);
    }

    private boolean isTlsListener(String listenerName) {
        return sslConfig != null && sslConfig.enabledListeners().contains(listenerName);
    }

    /**
     * A misspelled name in {@code security.ssl.enabled.listeners} would otherwise leave the
     * intended listener accepting plaintext without any notice.
     */
    private void checkTlsListenersExist(List<String> tlsListeners) {
        List<String> unknown = new ArrayList<>(tlsListeners);
        unknown.removeAll(listeners);
        if (!unknown.isEmpty()) {
            throw new IllegalConfigurationException(
                    "Listener(s) %s in '%s' are not Fluss protocol listeners %s. TLS is supported "
                            + "only on Fluss protocol listeners; check the name for a typo, or "
                            + "remove listeners served by another protocol (e.g. Kafka).",
                    unknown, ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key(), listeners);
        }
    }

    /**
     * Servers connect to each other over the internal listener with a client built from this server
     * configuration.
     *
     * <p>With {@code client.security.ssl.enabled} they communicate via TLS, so the internal
     * listener must be TLS-enabled exactly when this option is true. A mismatch in either direction
     * would fail every request between servers at runtime, so it is rejected at startup. The check
     * runs even without any server TLS configuration, to reject outbound TLS towards a plaintext
     * internal listener.
     */
    private void checkInternalListenerMatchesClientTls() {
        String internalListener = conf.get(ConfigOptions.INTERNAL_LISTENER_NAME);
        boolean internalListenerTls = isTlsListener(internalListener);
        boolean clientTls = conf.get(ConfigOptions.CLIENT_SSL_ENABLED);
        if (internalListenerTls != clientTls) {
            throw new IllegalConfigurationException(
                    "The internal listener '%s' (see '%s') is %s in '%s', but '%s' is %s. Servers "
                            + "connect to each other over the internal listener with the "
                            + "'client.security.ssl.*' options of the server configuration, so "
                            + "both must agree.",
                    internalListener,
                    ConfigOptions.INTERNAL_LISTENER_NAME.key(),
                    internalListenerTls ? "listed" : "not listed",
                    ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key(),
                    ConfigOptions.CLIENT_SSL_ENABLED.key(),
                    clientTls);
        }
    }

    /**
     * Servers connect to each other over the internal listener as clients, so {@code
     * client.security.protocol} must name the authentication protocol of the internal listener. A
     * mismatch would fail every request between servers at runtime, so it is rejected at startup.
     */
    private void checkInternalListenerMatchesClientProtocol() {
        String internalListener = conf.get(ConfigOptions.INTERNAL_LISTENER_NAME);
        // A listener without an entry authenticates with PLAINTEXT, see createChannelHandler.
        String listenerProtocol =
                conf.get(ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP)
                        .getOrDefault(
                                internalListener, PlainTextAuthenticationPlugin.AUTH_PROTOCOL);
        String clientProtocol = conf.get(ConfigOptions.CLIENT_SECURITY_PROTOCOL);
        if (!listenerProtocol.equalsIgnoreCase(clientProtocol)) {
            throw new IllegalConfigurationException(
                    "The internal listener '%s' (see '%s') uses the authentication protocol '%s' "
                            + "(see '%s'), but '%s' is '%s'. Servers connect to each other over "
                            + "the internal listener with the client options of the server "
                            + "configuration, so both must name the same protocol.",
                    internalListener,
                    ConfigOptions.INTERNAL_LISTENER_NAME.key(),
                    listenerProtocol,
                    ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(),
                    ConfigOptions.CLIENT_SECURITY_PROTOCOL.key(),
                    clientProtocol);
        }
    }

    // --- ServerReconfigurable ---

    @Override
    public void validate(Configuration newConfig) throws ConfigException {
        plainSaslServerConfigManager.validate(newConfig);
    }

    @Override
    public void validate(Configuration newConfig, @Nullable FlussPrincipal requester)
            throws ConfigException {
        plainSaslServerConfigManager.validate(newConfig, requester);
    }

    @Override
    public void reconfigure(Configuration newConfig) throws ConfigException {
        plainSaslServerConfigManager.reconfigure(newConfig);
    }
}
