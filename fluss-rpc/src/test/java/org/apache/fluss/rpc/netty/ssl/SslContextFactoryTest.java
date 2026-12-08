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

package org.apache.fluss.rpc.netty.ssl;

import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.IllegalConfigurationException;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBufAllocator;
import org.apache.fluss.shaded.netty4.io.netty.channel.Channel;
import org.apache.fluss.shaded.netty4.io.netty.channel.embedded.EmbeddedChannel;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslContext;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslHandler;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.util.SelfSignedCertificate;
import org.apache.fluss.shaded.netty4.io.netty.util.concurrent.Future;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link SslContextFactory} and {@link SslConfig}. */
class SslContextFactoryTest {

    @TempDir private Path tempDir;

    private Path keyStore;
    private Path trustStore;

    /** The same certificate and key as {@link #keyStore}, as PEM files. */
    private Path certificatePem;

    private Path keyPem;
    private Path caPem;

    @BeforeEach
    void setup() throws Exception {
        SelfSignedCertificate cert = TestSslUtils.generateCertificate("localhost");
        keyStore = TestSslUtils.createKeyStore(tempDir, "keystore.jks", cert);
        trustStore = TestSslUtils.createTrustStore(tempDir, "truststore.jks", cert);
        Path[] pem = TestSslUtils.writePemFiles(tempDir, "tls", cert);
        certificatePem = pem[0];
        keyPem = pem[1];
        caPem = pem[2];
    }

    @Test
    void testCreateServerSslContext() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, trustStore);

        SslContext sslContext = SslContextFactory.createServerSslContext(conf).get();
        assertThat(sslContext.isServer()).isTrue();
        assertThat(sslContext.newEngine(ByteBufAllocator.DEFAULT).getEnabledProtocols())
                .contains("TLSv1.2", "TLSv1.3");
    }

    @Test
    void testCreateClientSslContext() {
        Configuration conf = new Configuration();
        TestSslUtils.setClientSslConfig(conf, trustStore, keyStore);

        SslContext sslContext = SslContextFactory.createClientSslContext(conf).get();
        assertThat(sslContext.isClient()).isTrue();
    }

    @Test
    void testProtocolFiltering() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        conf.setString(ConfigOptions.SERVER_SSL_ENABLED_PROTOCOLS.key(), "TLSv1.2");

        SslContext sslContext = SslContextFactory.createServerSslContext(conf).get();
        assertThat(sslContext.newEngine(ByteBufAllocator.DEFAULT).getEnabledProtocols())
                .containsExactly("TLSv1.2");
    }

    @Test
    void testCipherSuiteFiltering() {
        String pinned = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256";
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        conf.setString(ConfigOptions.SERVER_SSL_ENABLED_PROTOCOLS.key(), "TLSv1.2");
        conf.setString(ConfigOptions.SERVER_SSL_CIPHER_SUITES.key(), pinned);

        SslContext sslContext = SslContextFactory.createServerSslContext(conf).get();
        assertThat(sslContext.newEngine(ByteBufAllocator.DEFAULT).getEnabledCipherSuites())
                .contains(pinned)
                .doesNotContain("TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384");
    }

    @Test
    void testKeyPasswordFallsBackToKeystorePassword() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);

        SslConfig config = SslConfig.fromServerConfig(conf).get();
        assertThat(config.keyPassword()).isEqualTo(TestSslUtils.PASSWORD);

        conf.setString(ConfigOptions.SERVER_SSL_KEY_PASSWORD.key(), "key-only-password");
        config = SslConfig.fromServerConfig(conf).get();
        assertThat(config.keyPassword()).isEqualTo("key-only-password");
    }

    @Test
    void testClientSslHandlerEndpointIdentification() {
        Configuration conf = new Configuration();
        TestSslUtils.setClientSslConfig(conf, trustStore, null);
        SslContext sslContext = SslContextFactory.createClientSslContext(conf).get();

        SslHandler httpsHandler =
                SslContextFactory.createClientSslHandler(
                        sslContext, ByteBufAllocator.DEFAULT, "localhost", 9123, "https");
        assertThat(httpsHandler.engine().getSSLParameters().getEndpointIdentificationAlgorithm())
                .isEqualTo("https");

        SslHandler noVerifyHandler =
                SslContextFactory.createClientSslHandler(
                        sslContext, ByteBufAllocator.DEFAULT, "localhost", 9123, "");
        assertThat(noVerifyHandler.engine().getSSLParameters().getEndpointIdentificationAlgorithm())
                .isNull();
    }

    @Test
    void testServerSslHandlerClientAuthRequirement() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, trustStore);
        SslContext sslContext = SslContextFactory.createServerSslContext(conf).get();

        SslHandler noClientAuth =
                SslContextFactory.createServerSslHandler(
                        sslContext, ByteBufAllocator.DEFAULT, false);
        assertThat(noClientAuth.engine().getNeedClientAuth()).isFalse();

        SslHandler requireClientAuth =
                SslContextFactory.createServerSslHandler(
                        sslContext, ByteBufAllocator.DEFAULT, true);
        assertThat(requireClientAuth.engine().getNeedClientAuth()).isTrue();
    }

    @Test
    void testServerAndClientNegotiateTls() throws Exception {
        Configuration serverConf = new Configuration();
        TestSslUtils.setServerSslConfig(serverConf, keyStore, null);
        Configuration clientConf = new Configuration();
        TestSslUtils.setClientSslConfig(clientConf, trustStore, null);

        HandshakeResult result = handshake(serverConf, clientConf, false);

        assertThat(result.clientHandshake.isSuccess()).isTrue();
        assertThat(result.serverHandshake.isSuccess()).isTrue();
        // Proves real encryption was negotiated (not a NULL/plaintext cipher).
        assertThat(result.clientHandler.engine().getSession().getProtocol()).startsWith("TLS");
        assertThat(result.clientHandler.engine().getSession().getCipherSuite())
                .doesNotContain("NULL");
    }

    @Test
    void testHostnameVerificationRejectsCertificateForAnotherHost() throws Exception {
        SelfSignedCertificate otherHost = TestSslUtils.generateCertificate("other.example.com");
        Path otherKeyStore = TestSslUtils.createKeyStore(tempDir, "other-keystore.jks", otherHost);
        Path otherTrustStore =
                TestSslUtils.createTrustStore(tempDir, "other-truststore.jks", otherHost);

        Configuration serverConf = new Configuration();
        TestSslUtils.setServerSslConfig(serverConf, otherKeyStore, null);
        Configuration clientConf = new Configuration();
        // the certificate is trusted; only the name it was issued for does not match the host.
        TestSslUtils.setClientSslConfig(clientConf, otherTrustStore, null);

        HandshakeResult result = handshake(serverConf, clientConf, false, "localhost", "https");

        assertThat(result.clientHandshake.isSuccess()).isFalse();
        assertThat(result.clientHandshake.cause()).hasMessageContaining("localhost");
    }

    @Test
    void testHostnameVerificationAcceptsMatchingCertificate() throws Exception {
        Configuration serverConf = new Configuration();
        TestSslUtils.setServerSslConfig(serverConf, keyStore, null);
        Configuration clientConf = new Configuration();
        TestSslUtils.setClientSslConfig(clientConf, trustStore, null);

        // same setup as the rejection above, with a certificate issued for the host dialled.
        HandshakeResult result = handshake(serverConf, clientConf, false, "localhost", "https");

        assertThat(result.clientHandshake.isSuccess()).isTrue();
    }

    @Test
    void testClientRejectsServerCertificateOutsideItsTruststore() throws Exception {
        SelfSignedCertificate untrusted = TestSslUtils.generateCertificate("localhost");
        Path untrustedTrustStore =
                TestSslUtils.createTrustStore(tempDir, "untrusted-truststore.jks", untrusted);

        Configuration serverConf = new Configuration();
        TestSslUtils.setServerSslConfig(serverConf, keyStore, null);
        Configuration clientConf = new Configuration();
        // trusts a different self-signed certificate than the one the server presents.
        TestSslUtils.setClientSslConfig(clientConf, untrustedTrustStore, null);

        HandshakeResult result = handshake(serverConf, clientConf, false);

        assertThat(result.clientHandshake.isSuccess()).isFalse();
        // both certificates are issued for localhost, so the JDK finds a trust anchor by name and
        // then rejects it on the signature: trust is decided by key, not by subject.
        assertThat(result.clientHandshake.cause())
                .hasMessageContaining("PKIX path validation failed");
    }

    @Test
    void testClientAuthRejectsClientWithoutCertificate() throws Exception {
        Configuration serverConf = new Configuration();
        TestSslUtils.setServerSslConfig(serverConf, keyStore, trustStore);
        TestSslUtils.setMutualTlsProtocolMap(serverConf);
        Configuration clientConf = new Configuration();
        // trusts the server, but presents no certificate of its own.
        TestSslUtils.setClientSslConfig(clientConf, trustStore, null);

        HandshakeResult result = handshake(serverConf, clientConf, true);

        // The server is the side that enforces client auth. Under TLS 1.3 the client sends its
        // Finished before the server validates the (missing) certificate, so the client's
        // handshake future completes successfully and only learns of the rejection from the
        // alert that follows.
        assertThat(result.serverHandshake.isSuccess()).isFalse();
        assertThat(result.serverHandshake.cause())
                .hasMessageContaining("Empty client certificate chain");
    }

    @Test
    void testClientAuthAcceptsClientWithCertificate() throws Exception {
        Configuration serverConf = new Configuration();
        TestSslUtils.setServerSslConfig(serverConf, keyStore, trustStore);
        TestSslUtils.setMutualTlsProtocolMap(serverConf);
        Configuration clientConf = new Configuration();
        TestSslUtils.setClientSslConfig(clientConf, trustStore, keyStore);

        HandshakeResult result = handshake(serverConf, clientConf, true);

        assertThat(result.clientHandshake.isSuccess()).isTrue();
        assertThat(result.serverHandshake.isSuccess()).isTrue();
    }

    @Test
    void testPkcs12KeyStoreAndTrustStore() throws Exception {
        SelfSignedCertificate cert = TestSslUtils.generateCertificate("localhost");
        Path p12KeyStore = TestSslUtils.createKeyStore(tempDir, "keystore.p12", "PKCS12", cert);
        Path p12TrustStore =
                TestSslUtils.createTrustStore(tempDir, "truststore.p12", "PKCS12", cert);

        Configuration serverConf = new Configuration();
        TestSslUtils.setServerSslConfig(serverConf, p12KeyStore, p12TrustStore);
        serverConf.setString(ConfigOptions.SERVER_SSL_KEYSTORE_TYPE.key(), "PKCS12");
        serverConf.setString(ConfigOptions.SERVER_SSL_TRUSTSTORE_TYPE.key(), "PKCS12");
        Configuration clientConf = new Configuration();
        TestSslUtils.setClientSslConfig(clientConf, p12TrustStore, p12KeyStore);
        clientConf.setString(ConfigOptions.CLIENT_SSL_KEYSTORE_TYPE.key(), "PKCS12");
        clientConf.setString(ConfigOptions.CLIENT_SSL_TRUSTSTORE_TYPE.key(), "PKCS12");

        HandshakeResult result = handshake(serverConf, clientConf, true);

        assertThat(result.clientHandshake.isSuccess()).isTrue();
        assertThat(result.serverHandshake.isSuccess()).isTrue();
    }

    /** The outcome of a full embedded-channel handshake between a server and a client handler. */
    private static class HandshakeResult {
        private final Future<Channel> serverHandshake;
        private final Future<Channel> clientHandshake;
        private final SslHandler clientHandler;

        private HandshakeResult(
                Future<Channel> serverHandshake,
                Future<Channel> clientHandshake,
                SslHandler clientHandler) {
            this.serverHandshake = serverHandshake;
            this.clientHandshake = clientHandshake;
            this.clientHandler = clientHandler;
        }
    }

    /**
     * Pump a TLS handshake between a server and a client handler built from the given
     * configurations, and return both handshake futures once they settle.
     */
    private static HandshakeResult handshake(
            Configuration serverConf, Configuration clientConf, boolean requireClientAuth) {
        // endpoint identification disabled: these tests are about the certificate exchange.
        return handshake(serverConf, clientConf, requireClientAuth, "localhost", "");
    }

    /**
     * Pump a TLS handshake, with the client dialling {@code host} and applying {@code
     * endpointIdentificationAlgorithm} to the server certificate it receives.
     */
    private static HandshakeResult handshake(
            Configuration serverConf,
            Configuration clientConf,
            boolean requireClientAuth,
            String host,
            String endpointIdentificationAlgorithm) {
        SslHandler serverHandler =
                SslContextFactory.createServerSslHandler(
                        SslContextFactory.createServerSslContext(serverConf).get(),
                        ByteBufAllocator.DEFAULT,
                        requireClientAuth);
        SslHandler clientHandler =
                SslContextFactory.createClientSslHandler(
                        SslContextFactory.createClientSslContext(clientConf).get(),
                        ByteBufAllocator.DEFAULT,
                        host,
                        9123,
                        endpointIdentificationAlgorithm);

        EmbeddedChannel serverChannel = new EmbeddedChannel(serverHandler);
        EmbeddedChannel clientChannel = new EmbeddedChannel(clientHandler);
        try {
            for (int i = 0;
                    i < 20
                            && !(clientHandler.handshakeFuture().isDone()
                                    && serverHandler.handshakeFuture().isDone());
                    i++) {
                transferOutbound(clientChannel, serverChannel);
                transferOutbound(serverChannel, clientChannel);
            }
            return new HandshakeResult(
                    serverHandler.handshakeFuture(),
                    clientHandler.handshakeFuture(),
                    clientHandler);
        } catch (Throwable rejected) {
            // A rejected handshake also propagates through the channel that decoded the alert.
            // The handshake futures already carry the outcome, which is what callers assert on.
            return new HandshakeResult(
                    serverHandler.handshakeFuture(),
                    clientHandler.handshakeFuture(),
                    clientHandler);
        } finally {
            releaseQuietly(clientChannel);
            releaseQuietly(serverChannel);
        }
    }

    /** {@link EmbeddedChannel#finishAndReleaseAll()} rethrows a failed handshake; ignore it. */
    private static void releaseQuietly(EmbeddedChannel channel) {
        try {
            channel.finishAndReleaseAll();
        } catch (Throwable ignored) {
            // asserted through the handshake futures instead.
        }
    }

    private static void transferOutbound(EmbeddedChannel from, EmbeddedChannel to) {
        Object msg;
        while ((msg = from.readOutbound()) != null) {
            to.writeInbound(msg);
        }
    }

    @Test
    void testServerConfigRequiresKeystore() {
        Configuration conf = new Configuration();
        conf.setString(ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key(), TestSslUtils.TLS_LISTENER);
        assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_KEYSTORE_PATH.key())
                .hasMessageContaining(ConfigOptions.SERVER_SSL_CERTIFICATE_PATH.key());
    }

    @Test
    void testServerConfigRequiresTruststoreForMtlsListener() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        TestSslUtils.setMutualTlsProtocolMap(conf);

        // without a truststore the server would validate client certificates against the JVM
        // default truststore, accepting anything issued by a public CA.
        assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_TRUSTSTORE_PATH.key())
                .hasMessageContaining(ConfigOptions.SERVER_SSL_CA_PATH.key())
                .hasMessageContaining(TestSslUtils.TLS_LISTENER);
    }

    @Test
    void testMtlsListenerWithTruststoreRequiresClientAuth() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, trustStore);
        TestSslUtils.setMutualTlsProtocolMap(conf);

        SslConfig config = SslConfig.fromServerConfig(conf).get();
        assertThat(config.clientAuthListeners()).containsExactly(TestSslUtils.TLS_LISTENER);
        assertThat(config.requiresClientAuth(TestSslUtils.TLS_LISTENER)).isTrue();
        assertThat(config.truststorePath()).isEqualTo(trustStore.toString());
    }

    @Test
    void testInvalidPrincipalMappingRulesAreRejected() {
        // checked without any TLS listener too, as the mTLS-without-TLS check is.
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.SERVER_SSL_PRINCIPAL_MAPPING_RULES, "RULE:^CN=(.*)$/$2/");

        assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_PRINCIPAL_MAPPING_RULES.key())
                .hasMessageContaining("group 2");

        conf.set(ConfigOptions.SERVER_SSL_PRINCIPAL_MAPPING_RULES, "RULE:^CN=(.*)$/$1/,DEFAULT");
        assertThat(SslConfig.fromServerConfig(conf)).isEmpty();
    }

    @Test
    void testNonMtlsListenerNeedsNoTruststore() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        conf.setString(
                ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(),
                TestSslUtils.TLS_LISTENER + ":PLAINTEXT");

        SslConfig config = SslConfig.fromServerConfig(conf).get();
        assertThat(config.clientAuthListeners()).isEmpty();
        assertThat(config.requiresClientAuth(TestSslUtils.TLS_LISTENER)).isFalse();
    }

    @Test
    void testMtlsListenerWithoutTlsIsRejected() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        // INTERNAL authenticates clients by certificate but carries no TLS to present one over.
        conf.setString(ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(), "INTERNAL:mTLS");

        assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("INTERNAL")
                .hasMessageContaining(ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key());
    }

    @Test
    void testMtlsListenerWithoutAnyTlsAtAllIsRejected() {
        Configuration conf = new Configuration();
        // no TLS anywhere: the config would otherwise be reported as simply having no TLS.
        conf.setString(ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(), "CLIENT:mTLS");

        assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("CLIENT")
                .hasMessageContaining(ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key());
    }

    @Test
    void testMtlsProtocolNameIsCaseInsensitive() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, trustStore);
        conf.setString(
                ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(),
                TestSslUtils.TLS_LISTENER + ":MTLS");

        // AuthenticationFactory matches authentication protocol names with equalsIgnoreCase.
        assertThat(
                        SslConfig.fromServerConfig(conf)
                                .get()
                                .requiresClientAuth(TestSslUtils.TLS_LISTENER))
                .isTrue();
    }

    @Test
    void testMissingKeystoreNamesTheFileAndTheOption() {
        Configuration conf = new Configuration();
        Path missing = tempDir.resolve("absent.jks");
        TestSslUtils.setServerSslConfig(conf, missing, null);

        assertThatThrownBy(() -> SslContextFactory.createServerSslContext(conf))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("server keystore")
                .hasMessageContaining(missing.toString())
                .hasMessageContaining(ConfigOptions.SERVER_SSL_KEYSTORE_PATH.key());
    }

    @Test
    void testPkcs12TruststoreWithoutPasswordIsRejected() throws Exception {
        SelfSignedCertificate cert = TestSslUtils.generateCertificate("localhost");
        Path p12TrustStore = TestSslUtils.createTrustStore(tempDir, "ts.p12", "PKCS12", cert);

        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, p12TrustStore);
        conf.setString(ConfigOptions.SERVER_SSL_TRUSTSTORE_TYPE.key(), "PKCS12");
        // PKCS12 keeps its contents under the store password and loads empty without it.
        conf.removeConfig(ConfigOptions.SERVER_SSL_TRUSTSTORE_PASSWORD);

        assertThatThrownBy(() -> SslContextFactory.createServerSslContext(conf))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("no trusted certificates")
                .hasMessageContaining(p12TrustStore.toString())
                .hasMessageContaining(ConfigOptions.SERVER_SSL_TRUSTSTORE_PASSWORD.key());
    }

    @Test
    void testJksTruststoreWithoutPasswordStillWorks() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, trustStore);
        // JKS reads its certificates without the store password, so this stays valid.
        conf.removeConfig(ConfigOptions.SERVER_SSL_TRUSTSTORE_PASSWORD);

        assertThat(SslContextFactory.createServerSslContext(conf)).isPresent();
    }

    @Test
    void testKeystoreWithoutPrivateKeyIsRejected() {
        Configuration conf = new Configuration();
        // the truststore holds a trusted certificate and no key, a plausible copy-paste mistake.
        TestSslUtils.setServerSslConfig(conf, trustStore, null);

        assertThatThrownBy(() -> SslContextFactory.createServerSslContext(conf))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("no private key")
                .hasMessageContaining(trustStore.toString())
                .hasMessageContaining(ConfigOptions.SERVER_SSL_KEYSTORE_PATH.key());
    }

    @Test
    void testClientKeystoreWithoutPrivateKeyIsRejected() {
        Configuration conf = new Configuration();
        TestSslUtils.setClientSslConfig(conf, trustStore, trustStore);

        assertThatThrownBy(() -> SslContextFactory.createClientSslContext(conf))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("no private key")
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key());
    }

    @Test
    void testWrongKeystorePasswordNamesThePasswordOption() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        conf.setString(ConfigOptions.SERVER_SSL_KEYSTORE_PASSWORD.key(), "not-the-password");

        assertThatThrownBy(() -> SslContextFactory.createServerSslContext(conf))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining(keyStore.toString())
                .hasMessageContaining(ConfigOptions.SERVER_SSL_KEYSTORE_PASSWORD.key());
    }

    @Test
    void testWrongKeyPasswordNamesTheKeyPasswordOption() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        // the store itself opens; only the private key inside it does not.
        conf.setString(ConfigOptions.SERVER_SSL_KEY_PASSWORD.key(), "not-the-key-password");

        assertThatThrownBy(() -> SslContextFactory.createServerSslContext(conf))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_KEY_PASSWORD.key())
                .hasMessageContaining(ConfigOptions.SERVER_SSL_KEYSTORE_PASSWORD.key());
    }

    @Test
    void testClientStoreFailureNamesTheClientOption() {
        Configuration conf = new Configuration();
        Path missing = tempDir.resolve("absent-truststore.jks");
        TestSslUtils.setClientSslConfig(conf, missing, null);

        assertThatThrownBy(() -> SslContextFactory.createClientSslContext(conf))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("client truststore")
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_TRUSTSTORE_PATH.key());
    }

    @Test
    void testServerConfigRejectsUnsupportedKeystoreType() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        conf.setString(ConfigOptions.SERVER_SSL_KEYSTORE_TYPE.key(), "JKS2");

        // caught here rather than as a KeyStoreException while the SSL context is built.
        assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_KEYSTORE_TYPE.key())
                .hasMessageContaining("JKS2");
    }

    @Test
    void testServerConfigRejectsUnsupportedTruststoreType() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, trustStore);
        conf.setString(ConfigOptions.SERVER_SSL_TRUSTSTORE_TYPE.key(), "NOPE");

        assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_TRUSTSTORE_TYPE.key())
                .hasMessageContaining("NOPE");
    }

    @Test
    void testStoreTypeOfAbsentStoreIsNotValidated() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        // no truststore is configured, so its type is never used to load anything.
        conf.setString(ConfigOptions.SERVER_SSL_TRUSTSTORE_TYPE.key(), "NOPE");

        assertThat(SslConfig.fromServerConfig(conf)).isPresent();
    }

    @Test
    void testStoreTypeIsCaseInsensitive() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        // JCA looks providers up case-insensitively, so accept what it accepts.
        conf.setString(ConfigOptions.SERVER_SSL_KEYSTORE_TYPE.key(), "jks");

        assertThat(SslConfig.fromServerConfig(conf)).isPresent();
    }

    @Test
    void testClientMutualTlsRequiresTlsEnabled() {
        Configuration conf = new Configuration();
        conf.setString(ConfigOptions.CLIENT_SECURITY_PROTOCOL.key(), "mTLS");
        conf.setString(ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key(), keyStore.toString());

        assertThatThrownBy(() -> SslConfig.fromClientConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_SECURITY_PROTOCOL.key())
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_ENABLED.key());
    }

    @Test
    void testClientMutualTlsRequiresKeystore() {
        Configuration conf = new Configuration();
        // trusts the server and speaks TLS, but has no certificate of its own to present.
        TestSslUtils.setClientSslConfig(conf, trustStore, null);
        conf.setString(ConfigOptions.CLIENT_SECURITY_PROTOCOL.key(), "mTLS");

        assertThatThrownBy(() -> SslConfig.fromClientConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key())
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_CERTIFICATE_PATH.key());
    }

    @Test
    void testClientMutualTlsWithTlsAndKeystoreIsAccepted() {
        Configuration conf = new Configuration();
        TestSslUtils.setClientSslConfig(conf, trustStore, keyStore);
        conf.setString(ConfigOptions.CLIENT_SECURITY_PROTOCOL.key(), "MTLS");

        // protocol names are compared ignoring case, as AuthenticationFactory compares them.
        assertThat(SslConfig.fromClientConfig(conf)).isPresent();
    }

    @Test
    void testClientConfigRejectsUnknownEndpointIdentificationAlgorithm() {
        Configuration conf = new Configuration();
        TestSslUtils.setClientSslConfig(conf, trustStore, null);
        conf.setString(ConfigOptions.CLIENT_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM.key(), "htps");

        // the JDK accepts the name and then fails every handshake with
        // "Unknown identification algorithm: htps".
        assertThatThrownBy(() -> SslConfig.fromClientConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(
                        ConfigOptions.CLIENT_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM.key())
                .hasMessageContaining("htps");
    }

    @Test
    void testClientConfigAcceptsKnownEndpointIdentificationAlgorithms() {
        for (String algorithm : new String[] {"https", "HTTPS", "ldaps", ""}) {
            Configuration conf = new Configuration();
            TestSslUtils.setClientSslConfig(conf, trustStore, null);
            conf.setString(
                    ConfigOptions.CLIENT_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM.key(), algorithm);

            assertThat(SslConfig.fromClientConfig(conf)).isPresent();
        }
    }

    @Test
    void testClientConfigRejectsUnsupportedTruststoreType() {
        Configuration conf = new Configuration();
        TestSslUtils.setClientSslConfig(conf, trustStore, null);
        conf.setString(ConfigOptions.CLIENT_SSL_TRUSTSTORE_TYPE.key(), "NOPE");

        assertThatThrownBy(() -> SslConfig.fromClientConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_TRUSTSTORE_TYPE.key())
                .hasMessageContaining("NOPE");
    }

    @Test
    void testDefaultProtocolsAreNarrowedToWhatTheJvmSupports() {
        // the 8u252 case: the JDK has no TLS 1.3, so the default must fall back to TLS 1.2
        // rather than fail validation on a list the operator never chose.
        assertThat(
                        SslConfig.narrowToSupported(
                                Arrays.asList("TLSv1.2", "TLSv1.3"),
                                new LinkedHashSet<>(Collections.singletonList("TLSv1.2")),
                                ConfigOptions.SERVER_SSL_ENABLED_PROTOCOLS))
                .containsExactly("TLSv1.2");
    }

    @Test
    void testDefaultProtocolsNoneSupportedIsRejected() {
        assertThatThrownBy(
                        () ->
                                SslConfig.narrowToSupported(
                                        Collections.singletonList("TLSv1.3"),
                                        new LinkedHashSet<>(Collections.singletonList("TLSv1.2")),
                                        ConfigOptions.SERVER_SSL_ENABLED_PROTOCOLS))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_ENABLED_PROTOCOLS.key());
    }

    @Test
    void testUnsetProtocolsAreAllSupportedOnThisJvm() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);

        // no explicit list: whatever comes out must be usable by this JVM.
        assertThat(SslConfig.fromServerConfig(conf).get().enabledProtocols()).isNotEmpty();
    }

    @Test
    void testServerConfigRejectsUnsupportedProtocol() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        conf.setString(ConfigOptions.SERVER_SSL_ENABLED_PROTOCOLS.key(), "TLSv1.2,TLSv1.4");

        // caught here rather than per connection, where the engine reports "Unsupported protocol"
        // without naming the option at fault.
        assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_ENABLED_PROTOCOLS.key())
                .hasMessageContaining("TLSv1.4");
    }

    @Test
    void testServerConfigRejectsEmptyProtocolList() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        conf.setString(ConfigOptions.SERVER_SSL_ENABLED_PROTOCOLS.key(), "");

        // an engine built with no enabled protocol starts fine and fails every handshake.
        assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_ENABLED_PROTOCOLS.key());
    }

    @Test
    void testServerConfigRejectsUnsupportedCipherSuite() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        conf.setString(
                ConfigOptions.SERVER_SSL_CIPHER_SUITES.key(),
                "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,TLS_BOGUS_CIPHER");

        assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_CIPHER_SUITES.key())
                .hasMessageContaining("TLS_BOGUS_CIPHER");
    }

    @Test
    void testClientConfigRejectsUnsupportedProtocol() {
        Configuration conf = new Configuration();
        TestSslUtils.setClientSslConfig(conf, trustStore, null);
        conf.setString(ConfigOptions.CLIENT_SSL_ENABLED_PROTOCOLS.key(), "TLSv13");

        assertThatThrownBy(() -> SslConfig.fromClientConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_ENABLED_PROTOCOLS.key())
                .hasMessageContaining("TLSv13");
    }

    @Test
    void testServerConfigEmptyWithoutEnabledListeners() {
        // key material alone does not switch TLS on: no listener is enabled.
        Configuration conf = new Configuration();
        conf.setString(ConfigOptions.SERVER_SSL_KEYSTORE_PATH.key(), keyStore.toString());
        conf.setString(ConfigOptions.SERVER_SSL_KEYSTORE_PASSWORD.key(), TestSslUtils.PASSWORD);

        assertThat(SslConfig.fromServerConfig(conf)).isNotPresent();
        assertThat(SslContextFactory.createServerSslContext(conf)).isNotPresent();
    }

    @Test
    void testClientConfigEmptyWhenSslDisabled() {
        Configuration conf = new Configuration();

        assertThat(SslConfig.fromClientConfig(conf)).isNotPresent();
        assertThat(SslContextFactory.createClientSslContext(conf)).isNotPresent();
    }

    @Test
    void testServerConfigExposesEnabledListeners() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);

        assertThat(SslConfig.fromServerConfig(conf).get().enabledListeners())
                .containsExactly(TestSslUtils.TLS_LISTENER);
        assertThat(SslConfig.fromClientConfig(clientConf()).get().enabledListeners()).isEmpty();
    }

    // ------------------------------------------------------------------------
    //  PEM files
    // ------------------------------------------------------------------------

    @Test
    void testPemServerAndClientNegotiateMutualTls() {
        Configuration serverConf = new Configuration();
        TestSslUtils.setServerPemConfig(serverConf, certificatePem, keyPem, caPem);
        TestSslUtils.setMutualTlsProtocolMap(serverConf);
        Configuration clientConf = new Configuration();
        TestSslUtils.setClientPemConfig(clientConf, caPem, certificatePem, keyPem);

        HandshakeResult result = handshake(serverConf, clientConf, true);

        assertThat(result.clientHandshake.isSuccess()).isTrue();
        assertThat(result.serverHandshake.isSuccess()).isTrue();
    }

    @Test
    void testPemAndStoreFilesCanBeMixed() {
        // The certificate and the trusted certificates are configured independently: here the
        // server reads PEM files for its certificate and a truststore, the client the reverse.
        Configuration serverConf = new Configuration();
        TestSslUtils.setServerPemConfig(serverConf, certificatePem, keyPem, null);
        serverConf.setString(ConfigOptions.SERVER_SSL_TRUSTSTORE_PATH.key(), trustStore.toString());
        serverConf.setString(
                ConfigOptions.SERVER_SSL_TRUSTSTORE_PASSWORD.key(), TestSslUtils.PASSWORD);
        TestSslUtils.setMutualTlsProtocolMap(serverConf);
        Configuration clientConf = new Configuration();
        TestSslUtils.setClientSslConfig(clientConf, null, keyStore);
        clientConf.setString(ConfigOptions.CLIENT_SSL_CA_PATH.key(), caPem.toString());

        HandshakeResult result = handshake(serverConf, clientConf, true);

        assertThat(result.clientHandshake.isSuccess()).isTrue();
        assertThat(result.serverHandshake.isSuccess()).isTrue();
    }

    @Test
    void testPemEcKey() throws Exception {
        SelfSignedCertificate ec = new SelfSignedCertificate("localhost", "EC", 256);
        Path[] pem = TestSslUtils.writePemFiles(tempDir, "ec", ec);
        Configuration serverConf = new Configuration();
        TestSslUtils.setServerPemConfig(serverConf, pem[0], pem[1], null);
        Configuration clientConf = new Configuration();
        TestSslUtils.setClientPemConfig(clientConf, pem[2], null, null);

        HandshakeResult result = handshake(serverConf, clientConf, false);

        assertThat(result.clientHandshake.isSuccess()).isTrue();
        assertThat(result.serverHandshake.isSuccess()).isTrue();
    }

    @Test
    void testPemCertificateChainIsServedInFileOrder() throws Exception {
        KeyStore.PrivateKeyEntry entry =
                TestSslUtils.generateCaSignedCertificate("localhost", false);
        Path chain =
                TestSslUtils.writeCertificatesPem(
                        tempDir, "chain.crt", entry.getCertificateChain());
        Path key = TestSslUtils.writePkcs8KeyPem(tempDir, "chain.key", entry.getPrivateKey());
        Path ca =
                TestSslUtils.writeCertificatesPem(
                        tempDir, "chain-ca.crt", entry.getCertificateChain()[1]);
        Configuration serverConf = new Configuration();
        TestSslUtils.setServerPemConfig(serverConf, chain, key, null);
        Configuration clientConf = new Configuration();
        TestSslUtils.setClientPemConfig(clientConf, ca, null, null);

        HandshakeResult result = handshake(serverConf, clientConf, false);

        assertThat(result.clientHandshake.isSuccess()).isTrue();
        assertThat(result.clientHandler.engine().getSession().getPeerCertificates())
                .containsExactly(entry.getCertificateChain());
    }

    @Test
    void testPemCertificateChainOrderIsLeftToThePeer() throws Exception {
        // The certificate is followed by a certificate that did not issue it, as when an
        // intermediate is missing, and by the CA twice. The server sends the chain as it is and
        // the client decides whether it can build a path to a CA it trusts.
        KeyStore.PrivateKeyEntry entry =
                TestSslUtils.generateCaSignedCertificate("localhost", false);
        Certificate caCert = entry.getCertificateChain()[1];
        Path chain =
                TestSslUtils.writeCertificatesPem(
                        tempDir,
                        "unordered.crt",
                        entry.getCertificateChain()[0],
                        TestSslUtils.generateCertificate("unrelated").cert(),
                        caCert,
                        caCert);
        Path key = TestSslUtils.writePkcs8KeyPem(tempDir, "unordered.key", entry.getPrivateKey());
        Path ca = TestSslUtils.writeCertificatesPem(tempDir, "unordered-ca.crt", caCert);
        Configuration serverConf = new Configuration();
        TestSslUtils.setServerPemConfig(serverConf, chain, key, null);
        Configuration clientConf = new Configuration();
        TestSslUtils.setClientPemConfig(clientConf, ca, null, null);

        HandshakeResult result = handshake(serverConf, clientConf, false);

        assertThat(result.clientHandshake.isSuccess()).isTrue();
        assertThat(result.serverHandshake.isSuccess()).isTrue();
    }

    @Test
    void testPemKeyFileMayHoldOtherBlocks() throws Exception {
        // The combined file of cert-manager: the certificate chain, then the key.
        String combined =
                new String(Files.readAllBytes(certificatePem), StandardCharsets.US_ASCII)
                        + new String(Files.readAllBytes(keyPem), StandardCharsets.US_ASCII);
        Path combinedPem = tempDir.resolve("tls-combined.pem");
        Files.write(combinedPem, combined.getBytes(StandardCharsets.US_ASCII));
        Configuration conf = new Configuration();
        TestSslUtils.setServerPemConfig(conf, certificatePem, combinedPem, null);

        assertThat(SslContextFactory.createServerSslContext(conf)).isPresent();
    }

    @Test
    void testPkcs1KeyIsRejectedWithConversionHint() throws Exception {
        Path pkcs1 =
                TestSslUtils.writeTraditionalKeyPem(
                        tempDir, "pkcs1.key", TestSslUtils.generateCertificate("localhost").key());
        // The key does not match the certificate either, but the format is reported first.
        assertRejectedKey(pkcs1, "a PKCS#1 key (BEGIN RSA PRIVATE KEY)");
    }

    @Test
    void testSec1KeyIsRejectedWithConversionHint() throws Exception {
        Path sec1 =
                TestSslUtils.writeTraditionalKeyPem(
                        tempDir,
                        "sec1.key",
                        new SelfSignedCertificate("localhost", "EC", 256).key());
        assertRejectedKey(sec1, "a SEC1 key (BEGIN EC PRIVATE KEY)");
    }

    @Test
    void testEncryptedKeyIsRejected() throws Exception {
        Path encrypted =
                TestSslUtils.writePem(
                        tempDir, "encrypted.key", "ENCRYPTED PRIVATE KEY", new byte[] {1, 2, 3});
        assertRejectedKey(encrypted, "an encrypted PKCS#8 key (BEGIN ENCRYPTED PRIVATE KEY)");
    }

    @Test
    void testKeyFileWithoutOneKeyIsRejected() throws Exception {
        assertRejectedKey(certificatePem, "no PEM private key");

        Path twoKeys =
                TestSslUtils.writePem(
                        tempDir,
                        "two.key",
                        "PRIVATE KEY",
                        Files.readAllBytes(keyPem),
                        Files.readAllBytes(keyPem));
        assertRejectedKey(twoKeys, "2 PEM private keys");
    }

    private void assertRejectedKey(Path key, String found) {
        Configuration conf = new Configuration();
        TestSslUtils.setServerPemConfig(conf, certificatePem, key, null);

        assertThatThrownBy(() -> SslContextFactory.createServerSslContext(conf))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("holds " + found + ".")
                .hasMessageContaining(key.toString())
                .hasMessageContaining(ConfigOptions.SERVER_SSL_KEY_PATH.key())
                .hasMessageContaining("openssl pkcs8 -topk8 -nocrypt")
                .hasMessageContaining("privateKey.encoding: PKCS8");
    }

    @Test
    void testKeyOfAnotherCertificateIsRejected() throws Exception {
        Path otherKey =
                TestSslUtils.writePkcs8KeyPem(
                        tempDir, "other.key", TestSslUtils.generateCertificate("localhost").key());
        Configuration conf = new Configuration();
        TestSslUtils.setServerPemConfig(conf, certificatePem, otherKey, null);

        assertThatThrownBy(() -> SslContextFactory.createServerSslContext(conf))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("does not belong")
                .hasMessageContaining(otherKey.toString())
                .hasMessageContaining(certificatePem.toString());
    }

    @Test
    void testChainNotStartingWithTheCertificateOfTheKeyIsRejected() throws Exception {
        KeyStore.PrivateKeyEntry entry =
                TestSslUtils.generateCaSignedCertificate("localhost", false);
        Path reversed =
                TestSslUtils.writeCertificatesPem(
                        tempDir,
                        "reversed.crt",
                        entry.getCertificateChain()[1],
                        entry.getCertificateChain()[0]);
        Path key = TestSslUtils.writePkcs8KeyPem(tempDir, "chain.key", entry.getPrivateKey());
        Configuration conf = new Configuration();
        TestSslUtils.setServerPemConfig(conf, reversed, key, null);

        assertThatThrownBy(() -> SslContextFactory.createServerSslContext(conf))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("does not belong to the first certificate");
    }

    @Test
    void testKeyPasswordCannotBeCombinedWithPemKey() {
        Configuration server = new Configuration();
        TestSslUtils.setServerPemConfig(server, certificatePem, keyPem, null);
        server.setString(ConfigOptions.SERVER_SSL_KEY_PASSWORD.key(), "secret");
        assertThatThrownBy(() -> SslConfig.fromServerConfig(server))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_KEY_PASSWORD.key())
                .hasMessageContaining(ConfigOptions.SERVER_SSL_KEY_PATH.key())
                .hasMessageContaining("unencrypted PKCS#8");

        Configuration client = new Configuration();
        TestSslUtils.setClientPemConfig(client, caPem, certificatePem, keyPem);
        client.setString(ConfigOptions.CLIENT_SSL_KEY_PASSWORD.key(), "secret");
        assertThatThrownBy(() -> SslConfig.fromClientConfig(client))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_KEY_PASSWORD.key())
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_KEY_PATH.key())
                .hasMessageContaining("unencrypted PKCS#8");
    }

    @Test
    void testCaFileWithSeveralCertificates() throws Exception {
        SelfSignedCertificate server = TestSslUtils.generateCertificate("localhost");
        Path[] serverPem = TestSslUtils.writePemFiles(tempDir, "server", server);
        // The client trusts the server only through the second certificate of the file.
        Path bundle =
                TestSslUtils.writeCertificatesPem(
                        tempDir,
                        "bundle-ca.crt",
                        TestSslUtils.generateCertificate("other").cert(),
                        server.cert());
        Configuration serverConf = new Configuration();
        TestSslUtils.setServerPemConfig(serverConf, serverPem[0], serverPem[1], null);
        Configuration clientConf = new Configuration();
        TestSslUtils.setClientPemConfig(clientConf, bundle, null, null);

        HandshakeResult result = handshake(serverConf, clientConf, false);

        assertThat(result.clientHandshake.isSuccess()).isTrue();
        assertThat(result.serverHandshake.isSuccess()).isTrue();
    }

    @Test
    void testCaFileWithoutCertificateIsRejected() throws Exception {
        Path empty = Files.createFile(tempDir.resolve("empty-ca.crt"));
        for (Path ca : new Path[] {empty, keyPem}) {
            Configuration conf = new Configuration();
            TestSslUtils.setClientPemConfig(conf, ca, null, null);

            assertThatThrownBy(() -> SslContextFactory.createClientSslContext(conf))
                    .isInstanceOf(FlussRuntimeException.class)
                    .hasMessageContaining("client CA file")
                    .hasMessageContaining(ca.toString())
                    .hasMessageContaining(ConfigOptions.CLIENT_SSL_CA_PATH.key());
        }
    }

    @Test
    void testMissingPemFileNamesTheFileAndTheOption() {
        Path missing = tempDir.resolve("absent.crt");
        Configuration conf = new Configuration();
        TestSslUtils.setServerPemConfig(conf, missing, keyPem, null);

        assertThatThrownBy(() -> SslContextFactory.createServerSslContext(conf))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("No server certificate file")
                .hasMessageContaining(missing.toString())
                .hasMessageContaining(ConfigOptions.SERVER_SSL_CERTIFICATE_PATH.key());
    }

    @Test
    void testPemServerConfig() {
        Configuration conf = new Configuration();
        TestSslUtils.setServerPemConfig(conf, certificatePem, keyPem, caPem);
        TestSslUtils.setMutualTlsProtocolMap(conf);

        // The CA file is enough to validate client certificates on an mTLS listener.
        SslConfig config = SslConfig.fromServerConfig(conf).get();
        assertThat(config.requiresClientAuth(TestSslUtils.TLS_LISTENER)).isTrue();
        assertThat(config.keystorePath()).isNull();
        assertThat(config.certificatePath()).isEqualTo(certificatePem.toString());
        assertThat(config.keyPath()).isEqualTo(keyPem.toString());
        assertThat(config.caPath()).isEqualTo(caPem.toString());
    }

    @Test
    void testClientMutualTlsWithPemCertificateIsAccepted() {
        Configuration conf = new Configuration();
        TestSslUtils.setClientPemConfig(conf, caPem, certificatePem, keyPem);
        conf.setString(ConfigOptions.CLIENT_SECURITY_PROTOCOL.key(), "mTLS");

        assertThat(SslConfig.fromClientConfig(conf)).isPresent();
    }

    @Test
    void testCertificateAndKeyMustBeSetTogether() {
        Configuration server = new Configuration();
        TestSslUtils.setServerSslConfig(server, keyStore, null);
        server.setString(ConfigOptions.SERVER_SSL_KEY_PATH.key(), keyPem.toString());
        assertThatThrownBy(() -> SslConfig.fromServerConfig(server))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_CERTIFICATE_PATH.key())
                .hasMessageContaining(ConfigOptions.SERVER_SSL_KEY_PATH.key());

        Configuration client = clientConf();
        client.setString(
                ConfigOptions.CLIENT_SSL_CERTIFICATE_PATH.key(), certificatePem.toString());
        assertThatThrownBy(() -> SslConfig.fromClientConfig(client))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_CERTIFICATE_PATH.key())
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_KEY_PATH.key());
    }

    @Test
    void testPemCertificateCannotBeCombinedWithKeystoreOptions() {
        for (ConfigOption<?> option :
                Arrays.asList(
                        ConfigOptions.SERVER_SSL_KEYSTORE_PATH,
                        ConfigOptions.SERVER_SSL_KEYSTORE_PASSWORD,
                        ConfigOptions.SERVER_SSL_KEYSTORE_TYPE)) {
            Configuration conf = new Configuration();
            TestSslUtils.setServerPemConfig(conf, certificatePem, keyPem, null);
            conf.setString(option.key(), "x");

            assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                    .isInstanceOf(IllegalConfigurationException.class)
                    .hasMessageContaining(ConfigOptions.SERVER_SSL_CERTIFICATE_PATH.key())
                    .hasMessageContaining(option.key());
        }

        Configuration client = new Configuration();
        TestSslUtils.setClientPemConfig(client, caPem, certificatePem, keyPem);
        client.setString(ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key(), keyStore.toString());
        assertThatThrownBy(() -> SslConfig.fromClientConfig(client))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_CERTIFICATE_PATH.key())
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key());
    }

    @Test
    void testCaFileCannotBeCombinedWithTruststoreOptions() {
        for (ConfigOption<?> option :
                Arrays.asList(
                        ConfigOptions.SERVER_SSL_TRUSTSTORE_PATH,
                        ConfigOptions.SERVER_SSL_TRUSTSTORE_PASSWORD,
                        ConfigOptions.SERVER_SSL_TRUSTSTORE_TYPE)) {
            Configuration conf = new Configuration();
            TestSslUtils.setServerPemConfig(conf, certificatePem, keyPem, caPem);
            conf.setString(option.key(), "x");

            assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                    .isInstanceOf(IllegalConfigurationException.class)
                    .hasMessageContaining(ConfigOptions.SERVER_SSL_CA_PATH.key())
                    .hasMessageContaining(option.key());
        }

        Configuration client = new Configuration();
        TestSslUtils.setClientPemConfig(client, caPem, null, null);
        client.setString(ConfigOptions.CLIENT_SSL_TRUSTSTORE_TYPE.key(), "PKCS12");
        assertThatThrownBy(() -> SslConfig.fromClientConfig(client))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_CA_PATH.key())
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_TRUSTSTORE_TYPE.key());
    }

    @Test
    void testDescribeFilesNamesEachConfiguredFile() {
        Configuration stores = new Configuration();
        TestSslUtils.setServerSslConfig(stores, keyStore, trustStore);
        SslConfig storeConfig = SslConfig.fromServerConfig(stores).get();
        assertThat(storeConfig.describeFiles())
                .isEqualTo(
                        String.format(
                                "the keystore '%s' and the truststore '%s'", keyStore, trustStore));
        assertThat(storeConfig.describeCertificateFile())
                .isEqualTo(String.format("the keystore '%s'", keyStore));

        Configuration pem = new Configuration();
        TestSslUtils.setServerPemConfig(pem, certificatePem, keyPem, caPem);
        SslConfig pemConfig = SslConfig.fromServerConfig(pem).get();
        assertThat(pemConfig.describeFiles())
                .isEqualTo(
                        String.format(
                                "the certificate file '%s', the key file '%s' and the CA file '%s'",
                                certificatePem, keyPem, caPem));
        assertThat(pemConfig.describeCertificateFile())
                .isEqualTo(String.format("the certificate file '%s'", certificatePem));

        Configuration noFiles = new Configuration();
        TestSslUtils.setClientSslConfig(noFiles, null, null);
        assertThat(SslConfig.fromClientConfig(noFiles).get().describeFiles())
                .isEqualTo("the JVM default truststore");
    }

    private Configuration clientConf() {
        Configuration conf = new Configuration();
        TestSslUtils.setClientSslConfig(conf, trustStore, null);
        return conf;
    }
}
