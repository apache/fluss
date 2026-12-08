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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.Password;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.IllegalConfigurationException;
import org.apache.fluss.security.auth.ssl.MutualTlsAuthenticationPlugin;
import org.apache.fluss.security.auth.ssl.SslPrincipalMapper;

import javax.annotation.Nullable;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;

import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.Security;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * The parsed and validated TLS configuration for one side (server or client) of an RPC connection.
 *
 * <p>This is a thin, immutable holder over the {@code security.ssl.*} (server) and {@code
 * client.security.ssl.*} (client) {@link ConfigOptions}. Whether TLS is enabled at all is also
 * encoded here: the {@link #fromServerConfig} / {@link #fromClientConfig} factory methods return
 * {@link Optional#empty()} when TLS is not enabled (no listener listed in {@code
 * security.ssl.enabled.listeners}, resp. {@code client.security.ssl.enabled} being false), so
 * callers never have to consult the raw configuration to make that decision. Validation that does
 * not depend on the actual key material (e.g. "a keystore must be configured for a TLS server",
 * "every configured TLS protocol and cipher suite is one this JVM supports") happens in the same
 * factory methods so misconfiguration fails fast with a clear message, instead of surfacing later
 * as an engine-level error on every connection.
 *
 * <p>The certificate and its private key come either from a keystore or from two PEM files ({@code
 * certificate.path} and {@code key.path}). The trusted certificates come either from a truststore
 * or from a PEM file ({@code ca.path}). Setting both the PEM option and the keystore or truststore
 * option for the same material fails.
 *
 * <p>The per-listener client-certificate requirement <b>is</b> held here: a listener whose {@code
 * security.protocol.map} entry is {@code mTLS} (matched by an exact listener name) must also be
 * listed in {@code security.ssl.enabled.listeners}, since certificate authentication has no
 * transport to run on otherwise. That relationship is validated even when no listener enables TLS,
 * so {@link #fromServerConfig} can reject a configuration it would otherwise report as having no
 * TLS at all. Such a listener requires a client certificate. The server checks it only against
 * trusted certificates configured for Fluss, never the JVM default truststore, so such a listener
 * needs {@code security.ssl.truststore.path} or {@code security.ssl.ca.path}. The server pipeline
 * reads the requirement per listener via {@link #requiresClientAuth(String)} instead of re-deriving
 * it from the raw configuration.
 */
@Internal
public final class SslConfig {

    /**
     * The {@code security.protocol.map} authentication protocol that requires a client certificate.
     * Matched case-insensitively, as {@code AuthenticationFactory} matches authentication protocol
     * names.
     */
    private static final String MUTUAL_TLS_AUTH_PROTOCOL =
            MutualTlsAuthenticationPlugin.AUTH_PROTOCOL;

    /** The endpoint identification algorithms the JDK implements for TLS. */
    private static final List<String> ENDPOINT_IDENTIFICATION_ALGORITHMS =
            Arrays.asList("https", "ldaps");

    /** Server-only: the listener names for which TLS is enabled (empty for a client config). */
    private final List<String> enabledListeners;

    /**
     * Server-only: the subset of {@link #enabledListeners} that requires a client certificate
     * (empty for a client config).
     */
    private final Set<String> clientAuthListeners;

    private final List<String> enabledProtocols;
    private final List<String> cipherSuites;

    @Nullable private final String keystorePath;
    @Nullable private final String keystorePassword;
    private final String keystoreType;
    @Nullable private final String keyPassword;

    @Nullable private final String truststorePath;
    @Nullable private final String truststorePassword;
    private final String truststoreType;

    @Nullable private final String certificatePath;
    @Nullable private final String keyPath;
    @Nullable private final String caPath;

    /**
     * Client-only: the endpoint identification algorithm (empty disables hostname verification).
     */
    private final String endpointIdentificationAlgorithm;

    /** How often to check the store files for changes. {@link Duration#ZERO} disables it. */
    private final Duration reloadInterval;

    private SslConfig(
            List<String> enabledListeners,
            Set<String> clientAuthListeners,
            List<String> enabledProtocols,
            List<String> cipherSuites,
            @Nullable String keystorePath,
            @Nullable String keystorePassword,
            String keystoreType,
            @Nullable String keyPassword,
            @Nullable String truststorePath,
            @Nullable String truststorePassword,
            String truststoreType,
            @Nullable String certificatePath,
            @Nullable String keyPath,
            @Nullable String caPath,
            String endpointIdentificationAlgorithm,
            Duration reloadInterval) {
        this.enabledListeners = enabledListeners;
        this.clientAuthListeners = clientAuthListeners;
        this.enabledProtocols = enabledProtocols;
        this.cipherSuites = cipherSuites;
        this.keystorePath = keystorePath;
        this.keystorePassword = keystorePassword;
        this.keystoreType = keystoreType;
        this.keyPassword = keyPassword;
        this.truststorePath = truststorePath;
        this.truststorePassword = truststorePassword;
        this.truststoreType = truststoreType;
        this.certificatePath = certificatePath;
        this.keyPath = keyPath;
        this.caPath = caPath;
        this.endpointIdentificationAlgorithm = endpointIdentificationAlgorithm;
        this.reloadInterval = reloadInterval;
    }

    /**
     * Build and validate the server-side TLS configuration, or {@link Optional#empty()} when TLS is
     * not enabled for any listener (i.e. {@code security.ssl.enabled.listeners} is unset or empty).
     */
    public static Optional<SslConfig> fromServerConfig(Configuration conf) {
        List<String> enabledListeners =
                orEmpty(conf.get(ConfigOptions.SERVER_SSL_ENABLED_LISTENERS));

        // The listener name is looked up exactly and the protocol name compared ignoring case,
        // because that is how each is resolved at runtime: FlussProtocolPlugin selects a listener's
        // authenticator with a plain map lookup on security.protocol.map, while
        // AuthenticationFactory matches a plugin to a protocol name with equalsIgnoreCase.
        // Matching listener names loosely here would classify a listener as mTLS that the server
        // then authenticates as PLAINTEXT.
        Set<String> clientAuthListeners =
                conf.get(ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP).entrySet().stream()
                        .filter(
                                entry ->
                                        MUTUAL_TLS_AUTH_PROTOCOL.equalsIgnoreCase(entry.getValue()))
                        .map(Map.Entry::getKey)
                        .collect(Collectors.toCollection(LinkedHashSet::new));

        // Checked before TLS is known to be enabled at all: a listener that authenticates clients
        // by certificate has no way to obtain one without TLS transport underneath it.
        Set<String> withoutTls = new LinkedHashSet<>(clientAuthListeners);
        withoutTls.removeAll(enabledListeners);
        if (!withoutTls.isEmpty()) {
            throw new IllegalConfigurationException(
                    "Listener(s) %s use the %s authentication protocol but are not listed in '%s'. "
                            + "%s requires TLS transport, so those listeners can neither present "
                            + "nor validate certificates.",
                    withoutTls,
                    MUTUAL_TLS_AUTH_PROTOCOL,
                    ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key(),
                    MUTUAL_TLS_AUTH_PROTOCOL);
        }

        // Validate the rules at startup. Otherwise the server would start with invalid rules and
        // then reject every mTLS connection.
        try {
            SslPrincipalMapper.fromRules(
                    conf.get(ConfigOptions.SERVER_SSL_PRINCIPAL_MAPPING_RULES));
        } catch (IllegalArgumentException e) {
            throw new IllegalConfigurationException(
                    String.format(
                            "Invalid '%s': %s",
                            ConfigOptions.SERVER_SSL_PRINCIPAL_MAPPING_RULES.key(), e.getMessage()),
                    e);
        }

        if (enabledListeners.isEmpty()) {
            return Optional.empty();
        }

        validatePemOptions(
                conf,
                ConfigOptions.SERVER_SSL_CERTIFICATE_PATH,
                ConfigOptions.SERVER_SSL_KEY_PATH,
                ConfigOptions.SERVER_SSL_CA_PATH,
                ConfigOptions.SERVER_SSL_KEY_PASSWORD,
                Arrays.asList(
                        ConfigOptions.SERVER_SSL_KEYSTORE_PATH,
                        ConfigOptions.SERVER_SSL_KEYSTORE_PASSWORD,
                        ConfigOptions.SERVER_SSL_KEYSTORE_TYPE),
                Arrays.asList(
                        ConfigOptions.SERVER_SSL_TRUSTSTORE_PATH,
                        ConfigOptions.SERVER_SSL_TRUSTSTORE_PASSWORD,
                        ConfigOptions.SERVER_SSL_TRUSTSTORE_TYPE));

        String keystorePath = conf.getString(ConfigOptions.SERVER_SSL_KEYSTORE_PATH);
        String certificatePath = conf.getString(ConfigOptions.SERVER_SSL_CERTIFICATE_PATH);
        if (keystorePath == null && certificatePath == null) {
            throw new IllegalConfigurationException(
                    "'%s', or '%s' and '%s', must be configured when any listener enables TLS via '%s'.",
                    ConfigOptions.SERVER_SSL_KEYSTORE_PATH.key(),
                    ConfigOptions.SERVER_SSL_CERTIFICATE_PATH.key(),
                    ConfigOptions.SERVER_SSL_KEY_PATH.key(),
                    ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key());
        }

        String truststorePath = conf.getString(ConfigOptions.SERVER_SSL_TRUSTSTORE_PATH);
        String caPath = conf.getString(ConfigOptions.SERVER_SSL_CA_PATH);
        if (!clientAuthListeners.isEmpty() && truststorePath == null && caPath == null) {
            throw new IllegalConfigurationException(
                    "'%s' or '%s' must be configured to validate client certificates for the %s "
                            + "listener(s) %s. Without it the server would validate client "
                            + "certificates against the JVM default truststore, accepting any "
                            + "certificate issued by a public CA.",
                    ConfigOptions.SERVER_SSL_TRUSTSTORE_PATH.key(),
                    ConfigOptions.SERVER_SSL_CA_PATH.key(),
                    MUTUAL_TLS_AUTH_PROTOCOL,
                    clientAuthListeners);
        }

        List<String> enabledProtocols =
                effectiveProtocols(conf, ConfigOptions.SERVER_SSL_ENABLED_PROTOCOLS);
        List<String> cipherSuites = orEmpty(conf.get(ConfigOptions.SERVER_SSL_CIPHER_SUITES));
        validateProtocolsAndCipherSuites(
                enabledProtocols,
                ConfigOptions.SERVER_SSL_ENABLED_PROTOCOLS,
                cipherSuites,
                ConfigOptions.SERVER_SSL_CIPHER_SUITES);

        String keystoreType = conf.getString(ConfigOptions.SERVER_SSL_KEYSTORE_TYPE);
        String truststoreType = conf.getString(ConfigOptions.SERVER_SSL_TRUSTSTORE_TYPE);
        validateStoreType(keystorePath, keystoreType, ConfigOptions.SERVER_SSL_KEYSTORE_TYPE);
        validateStoreType(truststorePath, truststoreType, ConfigOptions.SERVER_SSL_TRUSTSTORE_TYPE);

        return Optional.of(
                new SslConfig(
                        enabledListeners,
                        clientAuthListeners,
                        enabledProtocols,
                        cipherSuites,
                        keystorePath,
                        password(conf.get(ConfigOptions.SERVER_SSL_KEYSTORE_PASSWORD)),
                        keystoreType,
                        password(conf.get(ConfigOptions.SERVER_SSL_KEY_PASSWORD)),
                        truststorePath,
                        password(conf.get(ConfigOptions.SERVER_SSL_TRUSTSTORE_PASSWORD)),
                        truststoreType,
                        certificatePath,
                        conf.getString(ConfigOptions.SERVER_SSL_KEY_PATH),
                        caPath,
                        "",
                        reloadInterval(conf, ConfigOptions.SERVER_SSL_RELOAD_INTERVAL)));
    }

    /**
     * Build and validate the client-side TLS configuration, or {@link Optional#empty()} when TLS is
     * disabled (i.e. {@code client.security.ssl.enabled} is false).
     */
    public static Optional<SslConfig> fromClientConfig(Configuration conf) {
        // Mirrors the server side: a client that authenticates with a certificate needs TLS to
        // present it over, and a keystore to present it from. Both are checked before TLS is known
        // to be enabled, so the combination that disables TLS outright is rejected too.
        boolean mutualTls =
                MUTUAL_TLS_AUTH_PROTOCOL.equalsIgnoreCase(
                        conf.getString(ConfigOptions.CLIENT_SECURITY_PROTOCOL));
        if (mutualTls && !conf.get(ConfigOptions.CLIENT_SSL_ENABLED)) {
            throw new IllegalConfigurationException(
                    "'%s' is '%s', which requires TLS transport, but '%s' is false.",
                    ConfigOptions.CLIENT_SECURITY_PROTOCOL.key(),
                    MUTUAL_TLS_AUTH_PROTOCOL,
                    ConfigOptions.CLIENT_SSL_ENABLED.key());
        }
        if (mutualTls
                && conf.getString(ConfigOptions.CLIENT_SSL_KEYSTORE_PATH) == null
                && conf.getString(ConfigOptions.CLIENT_SSL_CERTIFICATE_PATH) == null) {
            throw new IllegalConfigurationException(
                    "'%s' is '%s', but neither '%s' nor '%s' is configured, so the client has no "
                            + "certificate to present to the server.",
                    ConfigOptions.CLIENT_SECURITY_PROTOCOL.key(),
                    MUTUAL_TLS_AUTH_PROTOCOL,
                    ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key(),
                    ConfigOptions.CLIENT_SSL_CERTIFICATE_PATH.key());
        }

        if (!conf.get(ConfigOptions.CLIENT_SSL_ENABLED)) {
            return Optional.empty();
        }

        validatePemOptions(
                conf,
                ConfigOptions.CLIENT_SSL_CERTIFICATE_PATH,
                ConfigOptions.CLIENT_SSL_KEY_PATH,
                ConfigOptions.CLIENT_SSL_CA_PATH,
                ConfigOptions.CLIENT_SSL_KEY_PASSWORD,
                Arrays.asList(
                        ConfigOptions.CLIENT_SSL_KEYSTORE_PATH,
                        ConfigOptions.CLIENT_SSL_KEYSTORE_PASSWORD,
                        ConfigOptions.CLIENT_SSL_KEYSTORE_TYPE),
                Arrays.asList(
                        ConfigOptions.CLIENT_SSL_TRUSTSTORE_PATH,
                        ConfigOptions.CLIENT_SSL_TRUSTSTORE_PASSWORD,
                        ConfigOptions.CLIENT_SSL_TRUSTSTORE_TYPE));

        List<String> enabledProtocols =
                effectiveProtocols(conf, ConfigOptions.CLIENT_SSL_ENABLED_PROTOCOLS);
        List<String> cipherSuites = orEmpty(conf.get(ConfigOptions.CLIENT_SSL_CIPHER_SUITES));
        validateProtocolsAndCipherSuites(
                enabledProtocols,
                ConfigOptions.CLIENT_SSL_ENABLED_PROTOCOLS,
                cipherSuites,
                ConfigOptions.CLIENT_SSL_CIPHER_SUITES);

        String endpointIdentificationAlgorithm =
                conf.getString(ConfigOptions.CLIENT_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM);
        validateEndpointIdentificationAlgorithm(endpointIdentificationAlgorithm);

        String keystorePath = conf.getString(ConfigOptions.CLIENT_SSL_KEYSTORE_PATH);
        String keystoreType = conf.getString(ConfigOptions.CLIENT_SSL_KEYSTORE_TYPE);
        String truststorePath = conf.getString(ConfigOptions.CLIENT_SSL_TRUSTSTORE_PATH);
        String truststoreType = conf.getString(ConfigOptions.CLIENT_SSL_TRUSTSTORE_TYPE);
        validateStoreType(keystorePath, keystoreType, ConfigOptions.CLIENT_SSL_KEYSTORE_TYPE);
        validateStoreType(truststorePath, truststoreType, ConfigOptions.CLIENT_SSL_TRUSTSTORE_TYPE);

        return Optional.of(
                new SslConfig(
                        Collections.emptyList(),
                        Collections.emptySet(),
                        enabledProtocols,
                        cipherSuites,
                        keystorePath,
                        conf.getString(ConfigOptions.CLIENT_SSL_KEYSTORE_PASSWORD),
                        keystoreType,
                        conf.getString(ConfigOptions.CLIENT_SSL_KEY_PASSWORD),
                        truststorePath,
                        conf.getString(ConfigOptions.CLIENT_SSL_TRUSTSTORE_PASSWORD),
                        truststoreType,
                        conf.getString(ConfigOptions.CLIENT_SSL_CERTIFICATE_PATH),
                        conf.getString(ConfigOptions.CLIENT_SSL_KEY_PATH),
                        conf.getString(ConfigOptions.CLIENT_SSL_CA_PATH),
                        endpointIdentificationAlgorithm,
                        reloadInterval(conf, ConfigOptions.CLIENT_SSL_RELOAD_INTERVAL)));
    }

    /**
     * The TLS protocols to enable. An explicitly configured list is taken as given, and validated
     * against this JVM. The default list is narrowed to what this JVM supports instead, so that a
     * JDK without TLS 1.3 - 8u252 and older - runs on TLS 1.2 rather than failing to start on a
     * default the operator never chose.
     */
    private static List<String> effectiveProtocols(
            Configuration conf, ConfigOption<List<String>> option) {
        Optional<List<String>> configured = conf.getOptional(option);
        if (configured.isPresent()) {
            return orEmpty(configured.get());
        }
        Set<String> supported =
                new LinkedHashSet<>(
                        Arrays.asList(supportedAlgorithmsProbe().getSupportedProtocols()));
        return narrowToSupported(orEmpty(option.defaultValue()), supported, option);
    }

    @VisibleForTesting
    static List<String> narrowToSupported(
            List<String> defaults, Set<String> supported, ConfigOption<List<String>> option) {
        List<String> usable =
                defaults.stream().filter(supported::contains).collect(Collectors.toList());
        if (usable.isEmpty()) {
            throw new IllegalConfigurationException(
                    "This JVM supports none of the default TLS protocols %s; it supports %s. "
                            + "Set '%s' explicitly.",
                    defaults, supported, option.key());
        }
        return usable;
    }

    /**
     * Reject protocol and cipher suite names this JVM does not support, and an empty protocol list.
     * Both are otherwise only caught when an {@link SSLEngine} is created, i.e. once per connection
     * and without naming the option at fault — and an empty protocol list is not caught at all: the
     * engine then comes up with no protocol enabled and every handshake fails.
     *
     * <p>Cipher suites are only checked against what the JVM supports, not against the enabled
     * protocols: which suites can actually be negotiated depends on the protocol version agreed
     * during the handshake, so pinning e.g. a TLS 1.3 suite alongside TLS 1.2 is a handshake
     * concern, not a configuration error. An empty cipher suite list is not an error either — it
     * selects the provider defaults.
     */
    private static void validateProtocolsAndCipherSuites(
            List<String> enabledProtocols,
            ConfigOption<List<String>> protocolsOption,
            List<String> cipherSuites,
            ConfigOption<List<String>> cipherSuitesOption) {
        if (enabledProtocols.isEmpty()) {
            throw new IllegalConfigurationException(
                    "'%s' must list at least one TLS protocol.", protocolsOption.key());
        }

        SSLEngine probe = supportedAlgorithmsProbe();

        List<String> unsupportedProtocols =
                unsupported(enabledProtocols, probe.getSupportedProtocols());
        if (!unsupportedProtocols.isEmpty()) {
            throw new IllegalConfigurationException(
                    "'%s' contains TLS protocol(s) not supported by this JVM: %s. Supported: %s.",
                    protocolsOption.key(),
                    unsupportedProtocols,
                    Arrays.asList(probe.getSupportedProtocols()));
        }

        List<String> unsupportedCipherSuites =
                unsupported(cipherSuites, probe.getSupportedCipherSuites());
        if (!unsupportedCipherSuites.isEmpty()) {
            throw new IllegalConfigurationException(
                    "'%s' contains cipher suite(s) not supported by this JVM: %s. Supported: %s.",
                    cipherSuitesOption.key(),
                    unsupportedCipherSuites,
                    Arrays.asList(probe.getSupportedCipherSuites()));
        }
    }

    /**
     * Reject an endpoint identification algorithm the JDK does not implement. An unknown name is
     * accepted by {@code SSLParameters} and only rejected once a handshake runs, as "Unknown
     * identification algorithm", i.e. on every connection. An empty value is valid and disables
     * hostname verification.
     */
    private static void validateEndpointIdentificationAlgorithm(@Nullable String algorithm) {
        if (algorithm == null || algorithm.trim().isEmpty()) {
            return;
        }
        boolean known =
                ENDPOINT_IDENTIFICATION_ALGORITHMS.stream()
                        .anyMatch(supported -> supported.equalsIgnoreCase(algorithm));
        if (!known) {
            throw new IllegalConfigurationException(
                    "'%s' is set to '%s', which the JDK does not implement, so every handshake "
                            + "would fail. Supported: %s, or empty to disable hostname "
                            + "verification.",
                    ConfigOptions.CLIENT_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM.key(),
                    algorithm,
                    ENDPOINT_IDENTIFICATION_ALGORITHMS);
        }
    }

    private static void validatePemOptions(
            Configuration conf,
            ConfigOption<String> certificatePathOption,
            ConfigOption<String> keyPathOption,
            ConfigOption<String> caPathOption,
            ConfigOption<?> keyPasswordOption,
            List<ConfigOption<?>> keystoreOptions,
            List<ConfigOption<?>> truststoreOptions) {
        if (conf.contains(certificatePathOption) != conf.contains(keyPathOption)) {
            throw new IllegalConfigurationException(
                    "'%s' and '%s' must be set together.",
                    certificatePathOption.key(), keyPathOption.key());
        }
        if (conf.contains(keyPathOption) && conf.contains(keyPasswordOption)) {
            throw new IllegalConfigurationException(
                    "'%s' cannot be set together with '%s'. The key file must hold an unencrypted "
                            + "PKCS#8 key. Remove '%s' and decrypt the key, e.g. with "
                            + "'openssl pkcs8 -topk8 -nocrypt -in <key> -out <new key>'.",
                    keyPasswordOption.key(), keyPathOption.key(), keyPasswordOption.key());
        }
        rejectCombination(conf, certificatePathOption, keystoreOptions);
        rejectCombination(conf, caPathOption, truststoreOptions);
    }

    private static void rejectCombination(
            Configuration conf,
            ConfigOption<String> pemOption,
            List<ConfigOption<?>> storeOptions) {
        if (!conf.contains(pemOption)) {
            return;
        }
        for (ConfigOption<?> storeOption : storeOptions) {
            if (conf.contains(storeOption)) {
                throw new IllegalConfigurationException(
                        "'%s' and '%s' cannot be set together. Configure either the PEM files or "
                                + "the store, not both.",
                        pemOption.key(), storeOption.key());
            }
        }
    }

    /**
     * Reject a keystore or truststore type this JVM has no provider for. Only the type of a store
     * that is actually configured is checked, since the type of an absent store is never used.
     * Without this the typo surfaces as a {@code KeyStoreException} while the SSL context is built,
     * which does not name the option at fault.
     */
    private static void validateStoreType(
            @Nullable String storePath, String storeType, ConfigOption<String> storeTypeOption) {
        if (storePath == null) {
            return;
        }
        try {
            KeyStore.getInstance(storeType);
        } catch (KeyStoreException e) {
            throw new IllegalConfigurationException(
                    "'%s' is set to '%s', which is not a keystore type supported by this JVM. Supported: %s.",
                    storeTypeOption.key(),
                    storeType,
                    new TreeSet<>(Security.getAlgorithms("KeyStore")));
        }
    }

    private static List<String> unsupported(List<String> configured, String[] supported) {
        Set<String> supportedSet = new HashSet<>(Arrays.asList(supported));
        return configured.stream()
                .filter(value -> !supportedSet.contains(value))
                .collect(Collectors.toList());
    }

    /**
     * An engine off the default JSSE context, used only for the protocol and cipher suite names it
     * reports as supported. Those come from the security provider, so they do not depend on the
     * configured key material.
     */
    private static SSLEngine supportedAlgorithmsProbe() {
        try {
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, null, null);
            return context.createSSLEngine();
        } catch (GeneralSecurityException e) {
            throw new FlussRuntimeException(
                    "Failed to determine the TLS protocols and cipher suites supported by this JVM.",
                    e);
        }
    }

    private static Duration reloadInterval(Configuration conf, ConfigOption<Duration> option) {
        Duration interval = conf.get(option);
        if (interval.isNegative() || (!interval.isZero() && interval.toMillis() == 0)) {
            throw new IllegalConfigurationException(
                    "'%s' must be 0 ms or at least 1 ms, but is %s. Use 0 ms to disable the check.",
                    option.key(), interval);
        }
        return interval;
    }

    @Nullable
    private static String password(@Nullable Password password) {
        return password == null ? null : password.value();
    }

    private static List<String> orEmpty(@Nullable List<String> list) {
        return list == null ? Collections.emptyList() : list;
    }

    /**
     * Server-only: the listener names for which TLS is enabled, as configured via {@code
     * security.ssl.enabled.listeners}. Never empty for a server-side config (an empty list means
     * TLS is off and {@link #fromServerConfig} returns no config at all); always empty for a
     * client-side config.
     */
    public List<String> enabledListeners() {
        return enabledListeners;
    }

    /**
     * Server-only: the TLS listeners that require a client certificate, i.e. those whose {@code
     * security.protocol.map} entry is {@code mTLS}. Always empty for a client-side config.
     */
    public Set<String> clientAuthListeners() {
        return clientAuthListeners;
    }

    /**
     * Whether {@code listenerName} requires a client certificate during the TLS handshake. When
     * this returns true, a truststore or a CA file is configured to check that certificate.
     */
    public boolean requiresClientAuth(String listenerName) {
        return clientAuthListeners.contains(listenerName);
    }

    public String[] enabledProtocols() {
        return enabledProtocols.toArray(new String[0]);
    }

    public List<String> cipherSuites() {
        return cipherSuites;
    }

    @Nullable
    public String keystorePath() {
        return keystorePath;
    }

    @Nullable
    public String keystorePassword() {
        return keystorePassword;
    }

    public String keystoreType() {
        return keystoreType;
    }

    /** The key password, falling back to the keystore password when not explicitly configured. */
    @Nullable
    public String keyPassword() {
        return keyPassword != null ? keyPassword : keystorePassword;
    }

    @Nullable
    public String truststorePath() {
        return truststorePath;
    }

    @Nullable
    public String truststorePassword() {
        return truststorePassword;
    }

    public String truststoreType() {
        return truststoreType;
    }

    @Nullable
    public String certificatePath() {
        return certificatePath;
    }

    @Nullable
    public String keyPath() {
        return keyPath;
    }

    @Nullable
    public String caPath() {
        return caPath;
    }

    /**
     * The file that holds the certificate, used for log messages.
     *
     * <p>Returns {@code the keystore '<path>'} or {@code the certificate file '<path>'}, or {@code
     * null} without a certificate.
     */
    @Nullable
    public String describeCertificateFile() {
        if (certificatePath != null) {
            return String.format("the certificate file '%s'", certificatePath);
        }
        return keystorePath == null ? null : String.format("the keystore '%s'", keystorePath);
    }

    /**
     * All configured key and trust files, used for log messages.
     *
     * <p>For example, {@code the keystore '<path>' and the truststore '<path>'}.
     */
    public String describeFiles() {
        List<String> files = new ArrayList<>();
        String certificateFile = describeCertificateFile();
        if (certificateFile != null) {
            files.add(certificateFile);
        }
        if (keyPath != null) {
            files.add(String.format("the key file '%s'", keyPath));
        }
        if (truststorePath != null) {
            files.add(String.format("the truststore '%s'", truststorePath));
        }
        if (caPath != null) {
            files.add(String.format("the CA file '%s'", caPath));
        }
        if (files.isEmpty()) {
            return "the JVM default truststore";
        }
        int last = files.size() - 1;
        return last == 0
                ? files.get(0)
                : String.join(", ", files.subList(0, last)) + " and " + files.get(last);
    }

    public String endpointIdentificationAlgorithm() {
        return endpointIdentificationAlgorithm;
    }

    public Duration reloadInterval() {
        return reloadInterval;
    }
}
