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

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.AuthenticationException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.metrics.Counter;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.groups.AbstractMetricGroup;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.metrics.util.NOPMetricsGroup;
import org.apache.fluss.rpc.TestingGatewayService;
import org.apache.fluss.rpc.messages.ApiVersionsRequest;
import org.apache.fluss.rpc.messages.ApiVersionsResponse;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.netty.server.NettyServer;
import org.apache.fluss.rpc.netty.server.RequestsMetrics;
import org.apache.fluss.rpc.netty.ssl.TestSslUtils;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslHandler;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.util.SelfSignedCertificate;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.SSLSession;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for a {@link NettyClient} with {@code client.security.ssl.enabled}. */
class NettyClientTlsTest {

    private static final String PLAINTEXT_LISTENER = "INTERNAL";

    @TempDir private Path tempDir;

    private NettyServer server;

    @AfterEach
    void teardown() throws Exception {
        if (server != null) {
            server.close();
        }
    }

    @Test
    void testRequestOverTls() throws Exception {
        SelfSignedCertificate cert = startServer("localhost");
        try (NettyClient client = newClient(clientConf(cert))) {
            ApiVersionsResponse response =
                    sendApiVersions(client, serverNode(TestSslUtils.TLS_LISTENER)).get();
            assertThat(response.getApiVersionsList()).isNotEmpty();

            // a real protocol and cipher suite were negotiated, not a plaintext fallback.
            SSLSession session =
                    client.connections()
                            .iterator()
                            .next()
                            .channel()
                            .pipeline()
                            .get(SslHandler.class)
                            .engine()
                            .getSession();
            assertThat(session.getProtocol()).startsWith("TLS");
            assertThat(session.getCipherSuite()).doesNotContain("NULL");
        }
    }

    @Test
    void testPlaintextListenerFailsFastAsNonRetriable() throws Exception {
        SelfSignedCertificate cert = startServer("localhost");
        try (NettyClient client = newClient(clientConf(cert))) {
            assertThatThrownBy(() -> sendApiVersions(client, serverNode(PLAINTEXT_LISTENER)).get())
                    .hasCauseInstanceOf(AuthenticationException.class);
        }
    }

    @Test
    void testUntrustedCertificateFailsAsNonRetriable() throws Exception {
        startServer("localhost");
        SelfSignedCertificate otherCert = TestSslUtils.generateCertificate("localhost");
        ServerNode node = serverNode(TestSslUtils.TLS_LISTENER);
        try (NettyClient client = newClient(clientConf(otherCert))) {
            assertFailedConnectionIsKept(client, node);
        }
    }

    @Test
    void testRejectedSaslCredentialsDoNotRepeatTlsHandshake() throws Exception {
        Configuration serverConf = new Configuration();
        serverConf.setString(
                ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(),
                TestSslUtils.TLS_LISTENER + ":sasl");
        serverConf.setString("security.sasl.enabled.mechanisms", "plain");
        serverConf.setString(
                "security.sasl.plain.jaas.config",
                "org.apache.fluss.security.auth.sasl.plain.PlainLoginModule required "
                        + "user_admin=\"admin-secret\";");
        SelfSignedCertificate cert = startServer("localhost", serverConf);

        Configuration conf = clientConf(cert);
        conf.setString("client.security.protocol", "sasl");
        conf.setString("client.security.sasl.mechanism", "PLAIN");
        conf.setString("client.security.sasl.username", "admin");
        conf.setString("client.security.sasl.password", "wrong-secret");
        try (NettyClient client = newClient(conf)) {
            assertFailedConnectionIsKept(client, serverNode(TestSslUtils.TLS_LISTENER));
        }
    }

    @Test
    void testRejectedClientCertificateFailsAsNonRetriable() throws Exception {
        Configuration serverConf = new Configuration();
        TestSslUtils.setMutualTlsProtocolMap(serverConf);
        serverConf.setString(
                ConfigOptions.SERVER_SSL_TRUSTSTORE_PATH.key(),
                TestSslUtils.createTrustStore(
                                tempDir,
                                "server-truststore.jks",
                                TestSslUtils.generateCertificate("client"))
                        .toString());
        serverConf.setString(
                ConfigOptions.SERVER_SSL_TRUSTSTORE_PASSWORD.key(), TestSslUtils.PASSWORD);
        SelfSignedCertificate cert = startServer("localhost", serverConf);

        // the client trusts the server, but presents no certificate of its own.
        try (NettyClient client = newClient(clientConf(cert))) {
            // With TLS 1.3 the server rejects the missing certificate only after the client
            // handshake has completed.
            assertThatThrownBy(
                            () ->
                                    sendApiVersions(client, serverNode(TestSslUtils.TLS_LISTENER))
                                            .get())
                    .hasCauseInstanceOf(AuthenticationException.class);
        }
    }

    @Test
    void testHandshakeTimeoutUsesConnectTimeout() throws Exception {
        SelfSignedCertificate cert = TestSslUtils.generateCertificate("localhost");
        Configuration conf = clientConf(cert);
        conf.set(ConfigOptions.CLIENT_CONNECT_TIMEOUT, Duration.ofSeconds(1));
        // the kernel completes the TCP connect into the backlog, but nothing ever answers the
        // ClientHello.
        try (ServerSocket silentServer = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
                NettyClient client = newClient(conf)) {
            ServerNode node =
                    new ServerNode(
                            1, "localhost", silentServer.getLocalPort(), ServerType.COORDINATOR);
            // Fails if the timeout is set after the SslHandler is added, since the handler then
            // schedules Netty's 10s default instead.
            assertThatThrownBy(() -> sendApiVersions(client, node).get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(RetriableException.class);
        }
    }

    @Test
    void testUnusableProtocolFailsFastAsNonRetriable() throws Exception {
        SelfSignedCertificate cert = startServer("localhost");
        // SSLv3 is supported by every JDK but disabled by its security policy, so it passes
        // configuration validation and the engine rejects it only when the handshake starts,
        // which happens synchronously while the SslHandler is added to the pipeline.
        Configuration conf = clientConf(cert);
        conf.setString(ConfigOptions.CLIENT_SSL_ENABLED_PROTOCOLS.key(), "SSLv3");
        try (NettyClient client = newClient(conf)) {
            assertThatThrownBy(
                            () ->
                                    sendApiVersions(client, serverNode(TestSslUtils.TLS_LISTENER))
                                            .get())
                    .hasCauseInstanceOf(AuthenticationException.class);
        }
    }

    @Test
    void testHostnameVerification() throws Exception {
        SelfSignedCertificate cert = startServer("other.host");

        try (NettyClient client = newClient(clientConf(cert))) {
            assertThatThrownBy(
                            () ->
                                    sendApiVersions(client, serverNode(TestSslUtils.TLS_LISTENER))
                                            .get())
                    .hasCauseInstanceOf(AuthenticationException.class);
        }

        Configuration noVerification = clientConf(cert);
        noVerification.setString(
                ConfigOptions.CLIENT_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM.key(), "");
        try (NettyClient client = newClient(noVerification)) {
            assertThat(sendApiVersions(client, serverNode(TestSslUtils.TLS_LISTENER)).get())
                    .isNotNull();
        }
    }

    @Test
    void testRotatedTruststoreIsUsedByNewConnections() throws Exception {
        SelfSignedCertificate serverCert = startServer("localhost");
        // The client starts with a truststore that does not trust the server.
        Configuration conf = clientConf(TestSslUtils.generateCertificate("localhost"));
        TestingClientMetricGroup metricGroup = TestingClientMetricGroup.newInstance();
        try (NettyClient client = new NettyClient(conf, metricGroup)) {
            TestSslUtils.createTrustStore(tempDir, "truststore.jks", serverCert);
            ServerNode node = serverNode(TestSslUtils.TLS_LISTENER);

            // The handshake uses the context loaded at startup and fails. The failure makes the
            // client reload the truststore on its reload thread.
            assertThatThrownBy(() -> sendApiVersions(client, node).get())
                    .hasCauseInstanceOf(AuthenticationException.class);
            assertThat(tlsCount(metricGroup, MetricNames.TLS_HANDSHAKE_FAILURES)).isOne();
            assertThat(tlsCount(metricGroup, MetricNames.TLS_HANDSHAKE_SUCCESSES)).isZero();

            // The failed connection stays for a while, then the client reconnects.
            retry(
                    Duration.ofSeconds(30),
                    () ->
                            assertThatCode(() -> sendApiVersions(client, node).get())
                                    .doesNotThrowAnyException());
            // Netty reports the failed handshake both as an event and as an exception. The
            // client counts it once.
            assertThat(tlsCount(metricGroup, MetricNames.TLS_HANDSHAKE_FAILURES)).isOne();
            assertThat(tlsCount(metricGroup, MetricNames.TLS_HANDSHAKE_SUCCESSES)).isOne();
        }
    }

    @Test
    void testRotatedKeystoreIsPresentedToNewConnections() throws Exception {
        SelfSignedCertificate trustedClientCert = TestSslUtils.generateCertificate("client");
        Configuration serverConf = new Configuration();
        TestSslUtils.setMutualTlsProtocolMap(serverConf);
        serverConf.setString(
                ConfigOptions.SERVER_SSL_TRUSTSTORE_PATH.key(),
                TestSslUtils.createTrustStore(tempDir, "server-truststore.jks", trustedClientCert)
                        .toString());
        serverConf.setString(
                ConfigOptions.SERVER_SSL_TRUSTSTORE_PASSWORD.key(), TestSslUtils.PASSWORD);
        SelfSignedCertificate serverCert = startServer("localhost", serverConf);

        // The client starts with a certificate that the server does not trust.
        Configuration conf = clientConf(serverCert);
        conf.setString(
                ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key(),
                TestSslUtils.createKeyStore(
                                tempDir,
                                "client-keystore.jks",
                                TestSslUtils.generateCertificate("client"))
                        .toString());
        conf.setString(ConfigOptions.CLIENT_SSL_KEYSTORE_PASSWORD.key(), TestSslUtils.PASSWORD);
        TestingClientMetricGroup metricGroup = TestingClientMetricGroup.newInstance();
        try (NettyClient client = new NettyClient(conf, metricGroup)) {
            TestSslUtils.createKeyStore(tempDir, "client-keystore.jks", trustedClientCert);
            ServerNode node = serverNode(TestSslUtils.TLS_LISTENER);

            assertThatThrownBy(() -> sendApiVersions(client, node).get())
                    .hasCauseInstanceOf(AuthenticationException.class);
            assertThat(tlsCount(metricGroup, MetricNames.TLS_HANDSHAKE_FAILURES)).isOne();

            retry(
                    Duration.ofSeconds(30),
                    () ->
                            assertThatCode(() -> sendApiVersions(client, node).get())
                                    .doesNotThrowAnyException());
            assertThat(tlsCount(metricGroup, MetricNames.TLS_HANDSHAKE_FAILURES)).isOne();
            // With TLS 1.3 the server rejects the client certificate after the client has
            // completed its handshake. The rejected connection then also counts as a success.
            assertThat(tlsCount(metricGroup, MetricNames.TLS_HANDSHAKE_SUCCESSES))
                    .isBetween(1L, 2L);
        }
    }

    @Test
    void testInvalidTlsConfigFailsClientCreation() {
        Configuration conf = new Configuration();
        TestSslUtils.setClientSslConfig(conf, tempDir.resolve("missing.jks"), null);

        assertThatThrownBy(() -> newClient(conf))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("missing.jks");
    }

    @Test
    void testInvalidOptionFailsBeforeTlsProviderStarts() {
        Configuration conf = new Configuration();
        TestSslUtils.setClientSslConfig(conf, tempDir.resolve("missing.jks"), null);
        conf.setString(ConfigOptions.CLIENT_CONNECT_TIMEOUT.key(), "not-a-duration");

        // The provider would fail on the missing truststore. Failing on the timeout instead shows
        // that no provider, and so no reload task, was created.
        assertThatThrownBy(() -> newClient(conf))
                .hasMessageContaining(ConfigOptions.CLIENT_CONNECT_TIMEOUT.key())
                .hasMessageNotContaining("missing.jks");
    }

    /**
     * Start a server with a TLS and a plaintext listener, presenting a certificate for {@code
     * fqdn}.
     */
    private SelfSignedCertificate startServer(String fqdn) throws Exception {
        return startServer(fqdn, new Configuration());
    }

    private SelfSignedCertificate startServer(String fqdn, Configuration serverConf)
            throws Exception {
        SelfSignedCertificate cert = TestSslUtils.generateCertificate(fqdn);
        TestSslUtils.setServerSslConfig(
                serverConf, TestSslUtils.createKeyStore(tempDir, "keystore.jks", cert), null);
        MetricGroup metricGroup = NOPMetricsGroup.newInstance();
        server =
                new NettyServer(
                        serverConf,
                        Arrays.asList(
                                new Endpoint("localhost", 0, TestSslUtils.TLS_LISTENER),
                                new Endpoint("localhost", 0, PLAINTEXT_LISTENER)),
                        new TestingGatewayService(),
                        metricGroup,
                        RequestsMetrics.createCoordinatorServerRequestMetrics(metricGroup));
        server.start();
        return cert;
    }

    /** A TLS client configuration trusting {@code cert}. */
    private Configuration clientConf(SelfSignedCertificate cert) throws Exception {
        Configuration conf = new Configuration();
        TestSslUtils.setClientSslConfig(
                conf, TestSslUtils.createTrustStore(tempDir, "truststore.jks", cert), null);
        return conf;
    }

    /**
     * The first request fails as non-retriable. The failed connection then stays for a while: the
     * next request fails with the same cause without another TLS handshake.
     */
    private static void assertFailedConnectionIsKept(NettyClient client, ServerNode node) {
        assertThatThrownBy(() -> sendApiVersions(client, node).get())
                .hasCauseInstanceOf(AuthenticationException.class);
        ServerConnection failed = client.connections().iterator().next();

        assertThatThrownBy(() -> sendApiVersions(client, node).get())
                .hasCauseInstanceOf(AuthenticationException.class);
        assertThat(client.connections()).containsExactly(failed);

        retry(Duration.ofSeconds(20), () -> assertThat(client.connections()).isEmpty());
    }

    private static long tlsCount(TestingClientMetricGroup metricGroup, String name) {
        AbstractMetricGroup tlsGroup = (AbstractMetricGroup) metricGroup.addGroup("tls");
        return ((Counter) tlsGroup.getMetrics().get(name)).getCount();
    }

    private static NettyClient newClient(Configuration conf) {
        return new NettyClient(conf, TestingClientMetricGroup.newInstance());
    }

    private ServerNode serverNode(String listenerName) {
        Endpoint endpoint =
                server.getBindEndpoints().stream()
                        .filter(e -> e.getListenerName().equals(listenerName))
                        .findFirst()
                        .get();
        // the advertised host name, which the certificate is issued for, not the bound address.
        return new ServerNode(1, "localhost", endpoint.getPort(), ServerType.COORDINATOR);
    }

    private static CompletableFuture<ApiVersionsResponse> sendApiVersions(
            NettyClient client, ServerNode node) {
        return client.sendRequest(
                        node,
                        ApiKeys.API_VERSIONS,
                        new ApiVersionsRequest()
                                .setClientSoftwareName("test")
                                .setClientSoftwareVersion("1.0"))
                .thenApply(ApiVersionsResponse.class::cast);
    }
}
