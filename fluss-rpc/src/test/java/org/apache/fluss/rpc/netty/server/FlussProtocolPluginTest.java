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
import org.apache.fluss.exception.AuthorizationException;
import org.apache.fluss.exception.ConfigException;
import org.apache.fluss.exception.IllegalConfigurationException;
import org.apache.fluss.rpc.netty.ssl.TestSslUtils;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.util.SelfSignedCertificate;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FlussProtocolPlugin}. */
class FlussProtocolPluginTest {

    private static final FlussPrincipal ROOT = new FlussPrincipal("root", "User");
    private static final FlussPrincipal OPERATOR = new FlussPrincipal("operator", "User");

    private final List<FlussProtocolPlugin> plugins = new ArrayList<>();

    @AfterEach
    void closePlugins() {
        plugins.forEach(FlussProtocolPlugin::close);
    }

    @Test
    void testAuthorizeSuperUserCredentialChanges() {
        FlussProtocolPlugin plugin = createPlugin(false);

        // a non-super user may change ordinary credentials
        Configuration addedAlice = credentials("root:root-pass,operator:new-pass,alice:alice-pass");
        assertThatCode(() -> plugin.validate(addedAlice, OPERATOR)).doesNotThrowAnyException();

        // but not the credentials of a configured super user
        Configuration changedRoot = credentials("root:new-root-pass,operator:operator-pass");
        assertThatThrownBy(() -> plugin.validate(changedRoot, OPERATOR))
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        "cannot modify credentials belonging to users in 'super.users'");

        // a super user may, and so may the server itself
        assertThatCode(() -> plugin.validate(changedRoot, ROOT)).doesNotThrowAnyException();
        assertThatCode(() -> plugin.validate(changedRoot, null)).doesNotThrowAnyException();
    }

    @Test
    void testAuthorizeSuperUserCredentialChangesIgnoringCase() {
        FlussProtocolPlugin plugin = createPlugin(true);

        // the super user lookup ignores the case of the principal name and type
        Configuration changedRoot = credentials("root:new-root-pass,operator:operator-pass");
        assertThatCode(() -> plugin.validate(changedRoot, new FlussPrincipal("ROOT", "USER")))
                .doesNotThrowAnyException();

        // renaming a super user by case only still changes super user credentials
        Configuration renamedRoot = credentials("ROOT:root-pass,operator:operator-pass");
        assertThatThrownBy(() -> plugin.validate(renamedRoot, OPERATOR))
                .isInstanceOf(AuthorizationException.class);
    }

    @Test
    void testTlsListenerWithoutKeystoreFailsSetup() {
        Configuration conf = new Configuration();
        conf.setString(ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key(), TestSslUtils.TLS_LISTENER);

        assertThatThrownBy(() -> tlsPlugin().setup(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_KEYSTORE_PATH.key());
    }

    @Test
    void testUnknownTlsListenerFailsSetup(@TempDir Path tempDir) throws Exception {
        SelfSignedCertificate cert = TestSslUtils.generateCertificate("localhost");
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(
                conf, TestSslUtils.createKeyStore(tempDir, "keystore.jks", cert), null);
        // a typo must not leave the intended listener on plaintext.
        conf.setString(ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key(), "CLIENTS");

        assertThatThrownBy(() -> tlsPlugin().setup(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("[CLIENTS]")
                .hasMessageContaining(ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key());
    }

    @Test
    void testTlsInternalListenerWithClientTlsPassesSetup(@TempDir Path tempDir) throws Exception {
        Configuration conf = tlsOnInternalListener(tempDir);
        conf.set(ConfigOptions.CLIENT_SSL_ENABLED, true);

        assertThatCode(() -> tlsPlugin().setup(conf)).doesNotThrowAnyException();
    }

    @Test
    void testTlsInternalListenerWithoutClientTlsFailsSetup(@TempDir Path tempDir) throws Exception {
        Configuration conf = tlsOnInternalListener(tempDir);

        assertThatThrownBy(() -> tlsPlugin().setup(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("internal listener '" + TestSslUtils.TLS_LISTENER + "'")
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_ENABLED.key() + "' is false");
    }

    @Test
    void testClientTlsWithPlaintextInternalListenerFailsSetup() {
        // no server TLS configuration at all, but servers would connect to each other over TLS.
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.INTERNAL_LISTENER_NAME, "INTERNAL");
        conf.set(ConfigOptions.CLIENT_SSL_ENABLED, true);

        assertThatThrownBy(() -> tlsPlugin().setup(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("internal listener 'INTERNAL'")
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_ENABLED.key() + "' is true");
    }

    @Test
    void testMisspelledInternalTlsListenerReportsTypo(@TempDir Path tempDir) throws Exception {
        Configuration conf = tlsOnInternalListener(tempDir);
        conf.set(ConfigOptions.CLIENT_SSL_ENABLED, true);
        // the typo, not the TLS mismatch it causes, is the error to report.
        conf.setString(ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key(), "CLIENTS");

        assertThatThrownBy(() -> tlsPlugin().setup(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("[CLIENTS]")
                .hasMessageNotContaining(ConfigOptions.CLIENT_SSL_ENABLED.key());
    }

    @Test
    void testMtlsInternalListenerRequiresMtlsClientProtocol(@TempDir Path tempDir)
            throws Exception {
        Configuration conf = mtlsOnInternalListener(tempDir);
        conf.set(ConfigOptions.CLIENT_SECURITY_PROTOCOL, "PLAINTEXT");

        assertThatThrownBy(() -> tlsPlugin().setup(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("internal listener '" + TestSslUtils.TLS_LISTENER + "'")
                .hasMessageContaining(
                        ConfigOptions.CLIENT_SECURITY_PROTOCOL.key() + "' is 'PLAINTEXT'");

        conf.set(ConfigOptions.CLIENT_SECURITY_PROTOCOL, "mTLS");
        assertThatCode(() -> tlsPlugin().setup(conf)).doesNotThrowAnyException();
    }

    @Test
    void testMtlsInternalListenerRejectsOwnCertificateOutsideSuperUsers(@TempDir Path tempDir)
            throws Exception {
        Configuration conf = mtlsOnInternalListener(tempDir);
        conf.set(ConfigOptions.SUPER_USERS, "User:admin");

        assertThatThrownBy(() -> tlsPlugin().setup(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key())
                .hasMessageContaining("'User:CN=localhost'")
                .hasMessageContaining(ConfigOptions.SUPER_USERS.key());
    }

    @Test
    void testMtlsInternalListenerRejectsOwnCertificateWithoutMappingRule(@TempDir Path tempDir)
            throws Exception {
        Configuration conf = mtlsOnInternalListener(tempDir);
        conf.set(ConfigOptions.SERVER_SSL_PRINCIPAL_MAPPING_RULES, "RULE:^CN=admin$/admin/");

        assertThatThrownBy(() -> tlsPlugin().setup(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("No principal mapping rule applies")
                .hasMessageContaining("'CN=localhost'");
    }

    @Test
    void testMtlsInternalListenerRejectsUntrustedOwnCertificate(@TempDir Path tempDir)
            throws Exception {
        Configuration conf = mtlsOnInternalListener(tempDir);
        // same subject, but a certificate that the server truststore does not hold.
        Path untrusted =
                TestSslUtils.createKeyStore(
                        tempDir, "untrusted.jks", TestSslUtils.generateCertificate("localhost"));
        conf.setString(ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key(), untrusted.toString());

        assertThatThrownBy(() -> tlsPlugin().setup(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("TLS handshake")
                .hasMessageContaining("internal listener '" + TestSslUtils.TLS_LISTENER + "'");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testMtlsInternalListenerChecksClientAuthKeyUsage(boolean clientAuth, @TempDir Path tempDir)
            throws Exception {
        KeyStore.PrivateKeyEntry cert =
                TestSslUtils.generateCaSignedCertificate("localhost", clientAuth);
        Path keyStore =
                TestSslUtils.createKeyStore(
                        tempDir, "issued.jks", "JKS", cert.getPrivateKey(), cert.getCertificate());
        Path trustStore =
                TestSslUtils.createTrustStore(
                        tempDir, "ca.jks", "JKS", cert.getCertificateChain()[1]);
        Configuration conf = mtlsOnInternalListener(tempDir);
        // one certificate in both roles, as server certificate and as client certificate.
        TestSslUtils.setServerSslConfig(conf, keyStore, trustStore);
        TestSslUtils.setClientSslConfig(conf, trustStore, keyStore);

        if (clientAuth) {
            assertThatCode(() -> tlsPlugin().setup(conf)).doesNotThrowAnyException();
        } else {
            assertThatThrownBy(() -> tlsPlugin().setup(conf))
                    .isInstanceOf(IllegalConfigurationException.class)
                    .hasMessageContaining("TLS handshake")
                    .hasMessageContaining("Extended key usage");
        }
    }

    @Test
    void testMtlsClientProtocolRequiresMtlsInternalListener(@TempDir Path tempDir)
            throws Exception {
        // the internal listener uses TLS with PLAINTEXT authentication, and rejects mTLS clients.
        Configuration conf = tlsOnInternalListener(tempDir);
        conf.set(ConfigOptions.CLIENT_SSL_ENABLED, true);
        conf.set(ConfigOptions.CLIENT_SECURITY_PROTOCOL, "mTLS");

        assertThatThrownBy(() -> tlsPlugin().setup(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("internal listener '" + TestSslUtils.TLS_LISTENER + "'")
                .hasMessageContaining("uses the authentication protocol 'PLAINTEXT'")
                .hasMessageContaining(ConfigOptions.CLIENT_SECURITY_PROTOCOL.key() + "' is 'mTLS'");
    }

    @Test
    void testSaslInternalListenerRequiresSaslClientProtocol() {
        Configuration conf = credentials("root:root-pass");
        conf.set(ConfigOptions.INTERNAL_LISTENER_NAME, "INTERNAL");
        conf.setString(ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(), "INTERNAL:sasl");
        conf.setString(ConfigOptions.SERVER_SASL_ENABLED_MECHANISMS_CONFIG.key(), "PLAIN");

        assertThatThrownBy(() -> tlsPlugin().setup(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("internal listener 'INTERNAL'")
                .hasMessageContaining("uses the authentication protocol 'sasl'")
                .hasMessageContaining(
                        ConfigOptions.CLIENT_SECURITY_PROTOCOL.key() + "' is 'PLAINTEXT'");

        // protocol names are compared ignoring case.
        conf.set(ConfigOptions.CLIENT_SECURITY_PROTOCOL, "SASL");
        assertThatCode(() -> tlsPlugin().setup(conf)).doesNotThrowAnyException();
    }

    @Test
    void testSaslClientProtocolRequiresSaslInternalListener() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.INTERNAL_LISTENER_NAME, "INTERNAL");
        conf.set(ConfigOptions.CLIENT_SECURITY_PROTOCOL, "SASL");

        assertThatThrownBy(() -> tlsPlugin().setup(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("uses the authentication protocol 'PLAINTEXT'")
                .hasMessageContaining(ConfigOptions.CLIENT_SECURITY_PROTOCOL.key() + "' is 'SASL'");
    }

    private static Configuration tlsOnInternalListener(Path tempDir) throws Exception {
        SelfSignedCertificate cert = TestSslUtils.generateCertificate("localhost");
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(
                conf, TestSslUtils.createKeyStore(tempDir, "keystore.jks", cert), null);
        conf.set(ConfigOptions.INTERNAL_LISTENER_NAME, TestSslUtils.TLS_LISTENER);
        return conf;
    }

    /** An mTLS internal listener, with client options that pass every startup check. */
    private static Configuration mtlsOnInternalListener(Path tempDir) throws Exception {
        SelfSignedCertificate cert = TestSslUtils.generateCertificate("localhost");
        Path keyStore = TestSslUtils.createKeyStore(tempDir, "keystore.jks", cert);
        Path trustStore = TestSslUtils.createTrustStore(tempDir, "truststore.jks", cert);
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, trustStore);
        TestSslUtils.setMutualTlsProtocolMap(conf);
        conf.set(ConfigOptions.INTERNAL_LISTENER_NAME, TestSslUtils.TLS_LISTENER);
        TestSslUtils.setClientSslConfig(conf, trustStore, keyStore);
        conf.set(ConfigOptions.CLIENT_SECURITY_PROTOCOL, "mTLS");
        // the DEFAULT mapping rule keeps the distinguished name.
        conf.set(ConfigOptions.SUPER_USERS, "User:CN=localhost");
        return conf;
    }

    @ParameterizedTest
    @CsvSource({
        "CLIENT, CLIENT:SASL, operator:alice; ;bob, Empty proxy target",
        "CLIENT, CLIENT:PLAINTEXT, operator:alice, matching SASL listener",
        "OTHER, 'OTHER:SASL,CLIENT:SASL', operator:alice, found 0",
        "CLIENT, client:SASL, operator:alice, found 0",
        "'CLIENT,client', 'CLIENT:SASL,client:SASL', operator:alice, found 2"
    })
    void testRejectInvalidProxyGrantsAtStartup(
            String listeners, String protocols, String grants, String error) {
        Configuration configuration = new Configuration();
        configuration.setString(ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(), protocols);
        String proxyUsersKey = "security.sasl.listener.name.client.plain.proxy-users";
        configuration.setString(proxyUsersKey, grants);
        FlussProtocolPlugin plugin =
                new FlussProtocolPlugin(
                        ServerType.COORDINATOR, Arrays.asList(listeners.split(",")));
        assertThatThrownBy(() -> plugin.setup(configuration))
                .isInstanceOf(ConfigException.class)
                .hasMessageContaining(error)
                .hasMessageContaining(proxyUsersKey);
    }

    /** A plugin with a TLS listener. The test closes it, which cancels its periodic file check. */
    private FlussProtocolPlugin tlsPlugin() {
        FlussProtocolPlugin plugin =
                new FlussProtocolPlugin(
                        ServerType.COORDINATOR,
                        Arrays.asList(TestSslUtils.TLS_LISTENER, "INTERNAL"));
        plugins.add(plugin);
        return plugin;
    }

    private static FlussProtocolPlugin createPlugin(boolean principalIgnoreCase) {
        Configuration configuration = credentials("root:root-pass,operator:operator-pass");
        configuration.set(ConfigOptions.SUPER_USERS, "User:root");
        configuration.set(ConfigOptions.SECURITY_ACL_PRINCIPAL_IGNORE_CASE, principalIgnoreCase);

        FlussProtocolPlugin plugin =
                new FlussProtocolPlugin(ServerType.COORDINATOR, Collections.emptyList());
        plugin.setup(configuration);
        return plugin;
    }

    private static Configuration credentials(String credentials) {
        Configuration configuration = new Configuration();
        configuration.setString(ConfigOptions.SERVER_SASL_CREDENTIALS.key(), credentials);
        return configuration;
    }
}
