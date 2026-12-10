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
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBufAllocator;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslContext;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslContextBuilder;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslHandler;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslProvider;

import javax.annotation.Nullable;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Paths;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.UnrecoverableKeyException;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.Optional;

/**
 * Builds Netty {@link SslContext}s and {@link SslHandler}s for the Fluss RPC layer from the {@code
 * security.ssl.*} (server) and {@code client.security.ssl.*} (client) configuration.
 *
 * <p>The JDK SSL provider is used for portability (it does not require a native OpenSSL binding to
 * be present on the host). Transport encryption is orthogonal to the application-level
 * authentication protocol: a TLS-enabled listener can run any authenticator. Mutual TLS is realized
 * by a listener whose auth protocol is {@code mTLS}; that per-listener client-certificate
 * requirement is parsed and validated by {@link SslConfig} and applied on the server handler
 * ({@link #createServerSslHandler}).
 *
 * <p>The certificate and key come from a keystore file or from PEM files, and the trusted
 * certificates from a truststore file or a PEM file. {@link PemReader} turns PEM files into an
 * in-memory {@link KeyStore} first, so everything after that step is the same for both.
 */
@Internal
public final class SslContextFactory {

    private SslContextFactory() {}

    /**
     * Build a server {@link SslContext} from the {@code security.ssl.*} configuration, or {@link
     * Optional#empty()} when TLS is not enabled for any listener.
     */
    public static Optional<SslContext> createServerSslContext(Configuration conf) {
        return SslConfig.fromServerConfig(conf).map(SslContextFactory::createServerSslContext);
    }

    /** Build a server {@link SslContext} from a parsed {@link SslConfig}. */
    public static SslContext createServerSslContext(SslConfig config) {
        return load(config, true, null).get().context();
    }

    /**
     * Build a client {@link SslContext} from the {@code client.security.ssl.*} configuration, or
     * {@link Optional#empty()} when TLS is disabled on the client.
     */
    public static Optional<SslContext> createClientSslContext(Configuration conf) {
        return SslConfig.fromClientConfig(conf).map(SslContextFactory::createClientSslContext);
    }

    /** Build a client {@link SslContext} from a parsed {@link SslConfig}. */
    public static SslContext createClientSslContext(SslConfig config) {
        return load(config, false, null).get().context();
    }

    /**
     * Read the key and trust files of {@code config} once and build a context from those bytes.
     *
     * <p>The fingerprint, the context, and the certificate of the result all come from the same
     * read, so they always describe the same version of the files, even while another process
     * replaces them.
     *
     * @param server whether to build a server or a client context
     * @param knownFingerprint the fingerprint of a previous result, or {@code null}
     * @return empty when the files still have {@code knownFingerprint}, otherwise the new context
     * @throws FlussRuntimeException when a file cannot be read or does not hold valid key material
     */
    static Optional<LoadedContext> load(
            SslConfig config, boolean server, @Nullable byte[] knownFingerprint) {
        Store keystore = server ? SERVER_KEYSTORE : CLIENT_KEYSTORE;
        Store truststore = server ? SERVER_TRUSTSTORE : CLIENT_TRUSTSTORE;
        Store certificateFile = server ? SERVER_CERTIFICATE : CLIENT_CERTIFICATE;
        Store keyFile = server ? SERVER_KEY : CLIENT_KEY;
        Store caFile = server ? SERVER_CA : CLIENT_CA;
        byte[] keystoreBytes = readStore(keystore, config.keystorePath());
        byte[] certificateBytes = readStore(certificateFile, config.certificatePath());
        byte[] keyBytes = readStore(keyFile, config.keyPath());
        byte[] truststoreBytes = readStore(truststore, config.truststorePath());
        byte[] caBytes = readStore(caFile, config.caPath());
        byte[] fingerprint =
                fingerprint(keystoreBytes, certificateBytes, keyBytes, truststoreBytes, caBytes);
        if (Arrays.equals(fingerprint, knownFingerprint)) {
            return Optional.empty();
        }

        // SslConfig guarantees a keystore or PEM files for a server, and that at most one of the
        // two is set. The client needs one only for mTLS.
        KeyManagerFactory kmf = null;
        X509Certificate certificate = null;
        if (keystoreBytes != null) {
            KeyStore keyStore =
                    loadKeyStore(
                            keystore,
                            config.keystorePath(),
                            config.keystoreType(),
                            config.keystorePassword(),
                            keystoreBytes);
            checkHoldsPrivateKey(keystore, keyStore, config.keystorePath());
            kmf =
                    keyManagerFactory(
                            keystore, config.keystorePath(), keyStore, config.keyPassword());
            certificate = earliestExpiringCertificate(keystore, config.keystorePath(), keyStore);
        } else if (certificateBytes != null) {
            KeyStore keyStore =
                    PemReader.keyStore(
                            certificateBytes,
                            describe(certificateFile, config.certificatePath()),
                            keyBytes,
                            describe(keyFile, config.keyPath()));
            kmf = keyManagerFactory(certificateFile, config.certificatePath(), keyStore, "");
            certificate =
                    earliestExpiringCertificate(
                            certificateFile, config.certificatePath(), keyStore);
        }
        SslContextBuilder builder =
                server ? SslContextBuilder.forServer(kmf) : SslContextBuilder.forClient();
        builder.sslProvider(SslProvider.JDK).protocols(config.enabledProtocols());
        if (!config.cipherSuites().isEmpty()) {
            builder.ciphers(config.cipherSuites());
        }
        if (truststoreBytes != null) {
            KeyStore trustStore =
                    loadKeyStore(
                            truststore,
                            config.truststorePath(),
                            config.truststoreType(),
                            config.truststorePassword(),
                            truststoreBytes);
            builder.trustManager(
                    trustManagerFactory(
                            truststore,
                            config.truststorePath(),
                            trustStore,
                            config.truststorePassword()));
        } else if (caBytes != null) {
            KeyStore trustStore = PemReader.trustStore(caBytes, describe(caFile, config.caPath()));
            builder.trustManager(trustManagerFactory(caFile, config.caPath(), trustStore, null));
        }
        // Present a client certificate when one is configured (required for mutual TLS).
        if (!server && kmf != null) {
            builder.keyManager(kmf);
        }
        try {
            return Optional.of(new LoadedContext(builder.build(), fingerprint, certificate));
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Failed to build the %s SSL context.", server ? "server" : "client"),
                    e);
        }
    }

    /**
     * Create a server-side {@link SslHandler} for a newly accepted channel. When {@code
     * requireClientAuth} is true the engine demands a client certificate during the handshake;
     * callers derive that per listener from {@link SslConfig#requiresClientAuth(String)}, which
     * only returns true when a truststore or a CA file is configured to check the certificate.
     */
    public static SslHandler createServerSslHandler(
            SslContext sslContext, ByteBufAllocator alloc, boolean requireClientAuth) {
        SslHandler handler = sslContext.newHandler(alloc);
        if (requireClientAuth) {
            handler.engine().setNeedClientAuth(true);
        }
        return handler;
    }

    /**
     * Create a client-side {@link SslHandler} for a connection to {@code host:port}, configuring
     * SNI and (optionally) hostname verification via the endpoint identification algorithm.
     */
    public static SslHandler createClientSslHandler(
            SslContext sslContext,
            ByteBufAllocator alloc,
            String host,
            int port,
            String endpointIdentificationAlgorithm) {
        SslHandler handler = sslContext.newHandler(alloc, host, port);
        SSLEngine engine = handler.engine();
        SSLParameters parameters = engine.getSSLParameters();
        // An empty algorithm disables hostname verification (Kafka semantics).
        parameters.setEndpointIdentificationAlgorithm(
                endpointIdentificationAlgorithm == null
                                || endpointIdentificationAlgorithm.trim().isEmpty()
                        ? null
                        : endpointIdentificationAlgorithm);
        engine.setSSLParameters(parameters);
        return handler;
    }

    private static KeyManagerFactory keyManagerFactory(
            Store store, String path, KeyStore keyStore, @Nullable String keyPassword) {
        try {
            KeyManagerFactory kmf =
                    KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(keyStore, keyPassword == null ? null : keyPassword.toCharArray());
            return kmf;
        } catch (UnrecoverableKeyException e) {
            // A PEM key file has no password option to point at.
            String hint =
                    store.keyPasswordKey == null
                            ? ""
                            : String.format(
                                    " Check '%s', which defaults to '%s' when not set.",
                                    store.keyPasswordKey, store.passwordKey);
            throw new FlussRuntimeException(
                    String.format(
                            "Cannot recover the private key from the %s at '%s'.%s",
                            store.what, path, hint),
                    e);
        } catch (GeneralSecurityException e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Failed to build a key manager from the %s at '%s'.", store.what, path),
                    e);
        }
    }

    private static TrustManagerFactory trustManagerFactory(
            Store store, String path, KeyStore trustStore, @Nullable String storePassword) {
        try {
            TrustManagerFactory tmf =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(trustStore);
            checkHoldsCertificate(store, tmf, path, storePassword);
            return tmf;
        } catch (GeneralSecurityException e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Failed to build a trust manager from the %s at '%s'.",
                            store.what, path),
                    e);
        }
    }

    /**
     * Reject a keystore that carries no private key, which a truststore pointed at by mistake does.
     * Such a store loads and builds a context without complaint, and then fails every handshake
     * with "No available authentication scheme" - on the server side only, so the client sees a
     * dropped connection with no cause at all.
     */
    private static void checkHoldsPrivateKey(Store store, KeyStore keyStore, String path) {
        try {
            Enumeration<String> aliases = keyStore.aliases();
            while (aliases.hasMoreElements()) {
                if (keyStore.isKeyEntry(aliases.nextElement())) {
                    return;
                }
            }
        } catch (KeyStoreException e) {
            throw new FlussRuntimeException(
                    String.format("Failed to read the %s at '%s'.", store.what, path), e);
        }
        throw new FlussRuntimeException(
                String.format(
                        "The %s at '%s', configured by '%s', holds no private key, only trusted "
                                + "certificates. A truststore is the usual thing to find there by "
                                + "mistake. Every TLS handshake would fail with \"No available "
                                + "authentication scheme\".",
                        store.what, path, store.pathKey));
    }

    /**
     * Reject a truststore the trust manager would find empty. A PKCS12 store keeps its contents
     * under the store password and loads with no entries at all when that password is missing,
     * without reporting anything; JKS reads its certificates either way, so the mistake only shows
     * on PKCS12. The handshake failure it produces - "the trustAnchors parameter must be non-empty"
     * - names neither the file nor the option.
     */
    private static void checkHoldsCertificate(
            Store store, TrustManagerFactory tmf, String path, @Nullable String storePassword) {
        for (TrustManager tm : tmf.getTrustManagers()) {
            if (tm instanceof X509TrustManager
                    && ((X509TrustManager) tm).getAcceptedIssuers().length > 0) {
                return;
            }
        }
        String hint =
                storePassword == null && store.passwordKey != null
                        ? String.format(
                                " A PKCS12 store loads empty when '%s' is not set.",
                                store.passwordKey)
                        : "";
        throw new FlussRuntimeException(
                String.format(
                        "The %s at '%s', configured by '%s', holds no trusted certificates.%s "
                                + "Every TLS handshake would fail with \"the trustAnchors "
                                + "parameter must be non-empty\".",
                        store.what, path, store.pathKey, hint));
    }

    private static String describe(Store store, String path) {
        return String.format("%s at '%s', configured by '%s'", store.what, path, store.pathKey);
    }

    /**
     * Read the bytes of a key or trust file, or {@code null} when no file is configured. Reading
     * follows symbolic links, so a replaced link target is read as well.
     */
    @Nullable
    private static byte[] readStore(Store store, @Nullable String path) {
        if (path == null) {
            return null;
        }
        try {
            return Files.readAllBytes(Paths.get(path));
        } catch (NoSuchFileException e) {
            throw new FlussRuntimeException(
                    String.format(
                            "No %s at '%s', configured by '%s'.", store.what, path, store.pathKey),
                    e);
        } catch (IOException e) {
            throw new FlussRuntimeException(
                    String.format("Failed to read the %s at '%s'.", store.what, path), e);
        }
    }

    /**
     * Returns the SHA-256 hash of the contents of the key and trust files. A reload compares it
     * with the hash of the loaded files to detect a change.
     */
    private static byte[] fingerprint(byte[]... files) {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new FlussRuntimeException("SHA-256 is not available.", e);
        }
        for (byte[] bytes : files) {
            // The length marks where one file ends and the next begins. -1 stands for no file.
            digest.update(ByteBuffer.allocate(4).putInt(bytes == null ? -1 : bytes.length).array());
            if (bytes != null) {
                digest.update(bytes);
            }
        }
        return digest.digest();
    }

    /**
     * The certificate that expires first among the certificate chains of all private key entries,
     * or {@code null} when no chain holds an X.509 certificate.
     */
    @Nullable
    private static X509Certificate earliestExpiringCertificate(
            Store store, String path, KeyStore keyStore) {
        X509Certificate earliest = null;
        try {
            Enumeration<String> aliases = keyStore.aliases();
            while (aliases.hasMoreElements()) {
                String alias = aliases.nextElement();
                if (!keyStore.isKeyEntry(alias)) {
                    continue;
                }
                Certificate[] chain = keyStore.getCertificateChain(alias);
                if (chain == null) {
                    continue;
                }
                for (Certificate certificate : chain) {
                    if (certificate instanceof X509Certificate) {
                        X509Certificate x509 = (X509Certificate) certificate;
                        if (earliest == null || x509.getNotAfter().before(earliest.getNotAfter())) {
                            earliest = x509;
                        }
                    }
                }
            }
        } catch (KeyStoreException e) {
            throw new FlussRuntimeException(
                    String.format("Failed to read the %s at '%s'.", store.what, path), e);
        }
        return earliest;
    }

    /**
     * Load a keystore or truststore from the bytes of its file, reporting a store password that
     * does not open the file with the file and the option that configures it, rather than letting
     * the bare JCA exception surface.
     */
    private static KeyStore loadKeyStore(
            Store store, String path, String type, @Nullable String password, byte[] bytes) {
        KeyStore keyStore;
        try {
            keyStore = KeyStore.getInstance(type);
        } catch (GeneralSecurityException e) {
            // unreachable for a config parsed by SslConfig, which validates the type up front.
            throw new FlussRuntimeException(
                    String.format(
                            "'%s' is set to the unsupported store type '%s'.", store.typeKey, type),
                    e);
        }
        try {
            keyStore.load(
                    new ByteArrayInputStream(bytes),
                    password == null ? null : password.toCharArray());
            return keyStore;
        } catch (IOException e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Failed to read the %s at '%s' as a '%s' store. A wrong '%s' is the "
                                    + "usual cause; the file may also be unreadable or not a "
                                    + "keystore at all.",
                            store.what, path, type, store.passwordKey),
                    e);
        } catch (GeneralSecurityException e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Failed to load the %s at '%s' as a '%s' store.",
                            store.what, path, type),
                    e);
        }
    }

    /**
     * A context together with the fingerprint of the files it was built from and the certificate
     * that expires first in its keystore or certificate file ({@code null} for a client without a
     * certificate).
     */
    static final class LoadedContext {
        private final SslContext context;
        private final byte[] fingerprint;
        @Nullable private final X509Certificate certificate;

        private LoadedContext(
                SslContext context, byte[] fingerprint, @Nullable X509Certificate certificate) {
            this.context = context;
            this.fingerprint = fingerprint;
            this.certificate = certificate;
        }

        SslContext context() {
            return context;
        }

        byte[] fingerprint() {
            return fingerprint;
        }

        @Nullable
        X509Certificate certificate() {
            return certificate;
        }
    }

    /**
     * The options that configure one key or trust file. Error messages include these option keys,
     * so the user knows which option to fix.
     */
    private static final class Store {
        private final String what;
        private final String pathKey;
        @Nullable private final String passwordKey;
        @Nullable private final String typeKey;
        @Nullable private final String keyPasswordKey;

        private Store(
                String what,
                String pathKey,
                @Nullable String passwordKey,
                @Nullable String typeKey,
                @Nullable String keyPasswordKey) {
            this.what = what;
            this.pathKey = pathKey;
            this.passwordKey = passwordKey;
            this.typeKey = typeKey;
            this.keyPasswordKey = keyPasswordKey;
        }

        private static Store pem(String what, String pathKey) {
            return new Store(what, pathKey, null, null, null);
        }
    }

    private static final Store SERVER_KEYSTORE =
            new Store(
                    "server keystore",
                    ConfigOptions.SERVER_SSL_KEYSTORE_PATH.key(),
                    ConfigOptions.SERVER_SSL_KEYSTORE_PASSWORD.key(),
                    ConfigOptions.SERVER_SSL_KEYSTORE_TYPE.key(),
                    ConfigOptions.SERVER_SSL_KEY_PASSWORD.key());

    private static final Store SERVER_TRUSTSTORE =
            new Store(
                    "server truststore",
                    ConfigOptions.SERVER_SSL_TRUSTSTORE_PATH.key(),
                    ConfigOptions.SERVER_SSL_TRUSTSTORE_PASSWORD.key(),
                    ConfigOptions.SERVER_SSL_TRUSTSTORE_TYPE.key(),
                    null);

    private static final Store CLIENT_KEYSTORE =
            new Store(
                    "client keystore",
                    ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key(),
                    ConfigOptions.CLIENT_SSL_KEYSTORE_PASSWORD.key(),
                    ConfigOptions.CLIENT_SSL_KEYSTORE_TYPE.key(),
                    ConfigOptions.CLIENT_SSL_KEY_PASSWORD.key());

    private static final Store CLIENT_TRUSTSTORE =
            new Store(
                    "client truststore",
                    ConfigOptions.CLIENT_SSL_TRUSTSTORE_PATH.key(),
                    ConfigOptions.CLIENT_SSL_TRUSTSTORE_PASSWORD.key(),
                    ConfigOptions.CLIENT_SSL_TRUSTSTORE_TYPE.key(),
                    null);

    private static final Store SERVER_CERTIFICATE =
            Store.pem("server certificate file", ConfigOptions.SERVER_SSL_CERTIFICATE_PATH.key());

    private static final Store SERVER_KEY =
            Store.pem("server key file", ConfigOptions.SERVER_SSL_KEY_PATH.key());

    private static final Store SERVER_CA =
            Store.pem("server CA file", ConfigOptions.SERVER_SSL_CA_PATH.key());

    private static final Store CLIENT_CERTIFICATE =
            Store.pem("client certificate file", ConfigOptions.CLIENT_SSL_CERTIFICATE_PATH.key());

    private static final Store CLIENT_KEY =
            Store.pem("client key file", ConfigOptions.CLIENT_SSL_KEY_PATH.key());

    private static final Store CLIENT_CA =
            Store.pem("client CA file", ConfigOptions.CLIENT_SSL_CA_PATH.key());
}
