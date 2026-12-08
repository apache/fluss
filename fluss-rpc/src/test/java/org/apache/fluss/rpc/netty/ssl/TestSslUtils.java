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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.util.SelfSignedCertificate;

import org.bouncycastle.asn1.pkcs.PrivateKeyInfo;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.ExtendedKeyUsage;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.cert.X509CertificateHolder;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;

import java.io.OutputStream;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;

/**
 * Test helpers for generating self-signed certificates and JKS keystores/truststores on the fly, so
 * TLS tests do not need committed key material. Backed by Netty's {@link SelfSignedCertificate},
 * which generates the certificate with BouncyCastle when it is on the classpath — hence the
 * test-scoped {@code bcpkix-jdk18on} dependency. Its fallback generator reaches into {@code
 * sun.security.x509}, which needs {@code --add-opens} from JDK 9 on and stops working altogether
 * from JDK 18 on.
 */
public class TestSslUtils {

    public static final String PASSWORD = "test-password";

    /** The listener name {@link #setServerSslConfig} enables TLS for. */
    public static final String TLS_LISTENER = "CLIENT";

    private TestSslUtils() {}

    /** Generate a self-signed certificate whose subject CN is {@code fqdn}. */
    public static SelfSignedCertificate generateCertificate(String fqdn) throws Exception {
        return new SelfSignedCertificate(fqdn);
    }

    /**
     * Generate a self-signed certificate whose subject CN is {@code fqdn}, valid from {@code
     * notBefore} to {@code notAfter}. X.509 stores both times in whole seconds.
     */
    public static SelfSignedCertificate generateCertificate(
            String fqdn, Date notBefore, Date notAfter) throws Exception {
        return new SelfSignedCertificate(fqdn, notBefore, notAfter);
    }

    /**
     * Generate a self-signed key and certificate for {@code fqdn} that lists {@code fqdn} and the
     * given IP addresses as subject alternative names (SAN).
     *
     * <p>{@link #generateCertificate} sets no SAN, and hostname verification matches an IP address
     * only against an IP SAN. A client that connects by IP address needs this variant.
     */
    public static KeyStore.PrivateKeyEntry generateCertificateWithSans(
            String fqdn, String... ipAddresses) throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        KeyPair keyPair = generator.generateKeyPair();
        X500Name name = new X500Name("CN=" + fqdn);
        long now = System.currentTimeMillis();
        List<GeneralName> sans = new ArrayList<>();
        sans.add(new GeneralName(GeneralName.dNSName, fqdn));
        for (String ipAddress : ipAddresses) {
            sans.add(new GeneralName(GeneralName.iPAddress, ipAddress));
        }
        X509CertificateHolder holder =
                new JcaX509v3CertificateBuilder(
                                name,
                                BigInteger.valueOf(now),
                                new Date(now - 86_400_000L),
                                new Date(now + 86_400_000L),
                                name,
                                keyPair.getPublic())
                        .addExtension(
                                Extension.subjectAlternativeName,
                                false,
                                new GeneralNames(sans.toArray(new GeneralName[0])))
                        .build(
                                new JcaContentSignerBuilder("SHA256withRSA")
                                        .build(keyPair.getPrivate()));
        return new KeyStore.PrivateKeyEntry(
                keyPair.getPrivate(),
                new Certificate[] {new JcaX509CertificateConverter().getCertificate(holder)});
    }

    /**
     * Generate a key and a certificate for {@code cn}, issued by a new certificate authority (CA).
     * The extended key usage of the certificate allows TLS server authentication, and TLS client
     * authentication only if {@code clientAuth} is true.
     *
     * <p>The JDK checks the extended key usage only for a certificate that a CA issued, not for a
     * certificate that the truststore holds itself.
     *
     * @return the key with the chain of the certificate and the CA certificate
     */
    public static KeyStore.PrivateKeyEntry generateCaSignedCertificate(
            String cn, boolean clientAuth) throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        KeyPair caKeyPair = generator.generateKeyPair();
        KeyPair keyPair = generator.generateKeyPair();
        X500Name caName = new X500Name("CN=Test CA");
        long now = System.currentTimeMillis();
        Date notBefore = new Date(now - 86_400_000L);
        Date notAfter = new Date(now + 86_400_000L);
        JcaX509CertificateConverter converter = new JcaX509CertificateConverter();
        JcaContentSignerBuilder signer = new JcaContentSignerBuilder("SHA256withRSA");
        Certificate caCert =
                converter.getCertificate(
                        new JcaX509v3CertificateBuilder(
                                        caName,
                                        BigInteger.valueOf(now),
                                        notBefore,
                                        notAfter,
                                        caName,
                                        caKeyPair.getPublic())
                                .addExtension(
                                        Extension.basicConstraints,
                                        true,
                                        new BasicConstraints(true))
                                .build(signer.build(caKeyPair.getPrivate())));
        KeyPurposeId[] purposes =
                clientAuth
                        ? new KeyPurposeId[] {
                            KeyPurposeId.id_kp_serverAuth, KeyPurposeId.id_kp_clientAuth
                        }
                        : new KeyPurposeId[] {KeyPurposeId.id_kp_serverAuth};
        Certificate cert =
                converter.getCertificate(
                        new JcaX509v3CertificateBuilder(
                                        caName,
                                        BigInteger.valueOf(now + 1),
                                        notBefore,
                                        notAfter,
                                        new X500Name("CN=" + cn),
                                        keyPair.getPublic())
                                .addExtension(
                                        Extension.extendedKeyUsage,
                                        false,
                                        new ExtendedKeyUsage(purposes))
                                .build(signer.build(caKeyPair.getPrivate())));
        return new KeyStore.PrivateKeyEntry(keyPair.getPrivate(), new Certificate[] {cert, caCert});
    }

    /** Create a JKS keystore file holding the private key and certificate of {@code cert}. */
    public static Path createKeyStore(Path dir, String fileName, SelfSignedCertificate cert)
            throws Exception {
        return createKeyStore(dir, fileName, "JKS", cert);
    }

    /**
     * Create a keystore file of the given {@code storeType} (as accepted by {@code
     * security.ssl.keystore.type}) holding the private key and certificate of {@code cert}.
     */
    public static Path createKeyStore(
            Path dir, String fileName, String storeType, SelfSignedCertificate cert)
            throws Exception {
        return createKeyStore(dir, fileName, storeType, cert.key(), cert.cert());
    }

    /**
     * Create a keystore file of the given {@code storeType} holding {@code key} and {@code cert}.
     */
    public static Path createKeyStore(
            Path dir, String fileName, String storeType, PrivateKey key, Certificate cert)
            throws Exception {
        KeyStore keyStore = KeyStore.getInstance(storeType);
        keyStore.load(null, null);
        keyStore.setKeyEntry("key", key, PASSWORD.toCharArray(), new Certificate[] {cert});
        return store(dir, fileName, keyStore);
    }

    /** Create a JKS truststore file trusting the certificate of {@code cert}. */
    public static Path createTrustStore(Path dir, String fileName, SelfSignedCertificate cert)
            throws Exception {
        return createTrustStore(dir, fileName, "JKS", cert);
    }

    /**
     * Create a truststore file of the given {@code storeType} (as accepted by {@code
     * security.ssl.truststore.type}) trusting the certificate of {@code cert}.
     */
    public static Path createTrustStore(
            Path dir, String fileName, String storeType, SelfSignedCertificate cert)
            throws Exception {
        return createTrustStore(dir, fileName, storeType, cert.cert());
    }

    /** Create a truststore file of the given {@code storeType} trusting each of {@code certs}. */
    public static Path createTrustStore(
            Path dir, String fileName, String storeType, Certificate... certs) throws Exception {
        KeyStore trustStore = KeyStore.getInstance(storeType);
        trustStore.load(null, null);
        for (int i = 0; i < certs.length; i++) {
            trustStore.setCertificateEntry("cert" + i, certs[i]);
        }
        return store(dir, fileName, trustStore);
    }

    /** Write {@code certs} as PEM {@code CERTIFICATE} blocks, in the given order. */
    public static Path writeCertificatesPem(Path dir, String fileName, Certificate... certs)
            throws Exception {
        byte[][] blocks = new byte[certs.length][];
        for (int i = 0; i < certs.length; i++) {
            blocks[i] = certs[i].getEncoded();
        }
        return writePem(dir, fileName, "CERTIFICATE", blocks);
    }

    /** Write {@code key} as an unencrypted PKCS#8 PEM key ({@code BEGIN PRIVATE KEY}). */
    public static Path writePkcs8KeyPem(Path dir, String fileName, PrivateKey key)
            throws Exception {
        return writePem(dir, fileName, "PRIVATE KEY", key.getEncoded());
    }

    /**
     * Write an RSA {@code key} as a PKCS#1 PEM key ({@code BEGIN RSA PRIVATE KEY}), or an EC key as
     * a SEC1 PEM key ({@code BEGIN EC PRIVATE KEY}). These are the formats of {@code openssl} and
     * of cert-manager by default.
     */
    public static Path writeTraditionalKeyPem(Path dir, String fileName, PrivateKey key)
            throws Exception {
        byte[] der =
                PrivateKeyInfo.getInstance(key.getEncoded())
                        .parsePrivateKey()
                        .toASN1Primitive()
                        .getEncoded();
        String label = "EC".equals(key.getAlgorithm()) ? "EC PRIVATE KEY" : "RSA PRIVATE KEY";
        return writePem(dir, fileName, label, der);
    }

    /** Write each of {@code blocks} as a PEM block with {@code label}, in 64-character lines. */
    public static Path writePem(Path dir, String fileName, String label, byte[]... blocks)
            throws Exception {
        StringBuilder pem = new StringBuilder();
        Base64.Encoder encoder =
                Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII));
        for (byte[] block : blocks) {
            pem.append("-----BEGIN ").append(label).append("-----\n");
            pem.append(encoder.encodeToString(block)).append('\n');
            pem.append("-----END ").append(label).append("-----\n");
        }
        Path path = dir.resolve(fileName);
        Files.write(path, pem.toString().getBytes(StandardCharsets.US_ASCII));
        return path;
    }

    /**
     * Write the certificate, the PKCS#8 key and, as the CA file, the certificate again of {@code
     * cert} as {@code <prefix>.crt}, {@code <prefix>.key} and {@code <prefix>-ca.crt}. A
     * self-signed certificate is its own CA.
     *
     * @return the certificate, key and CA file, in this order
     */
    public static Path[] writePemFiles(Path dir, String prefix, SelfSignedCertificate cert)
            throws Exception {
        return new Path[] {
            writeCertificatesPem(dir, prefix + ".crt", cert.cert()),
            writePkcs8KeyPem(dir, prefix + ".key", cert.key()),
            writeCertificatesPem(dir, prefix + "-ca.crt", cert.cert())
        };
    }

    private static Path store(Path dir, String fileName, KeyStore keyStore) throws Exception {
        Path path = dir.resolve(fileName);
        try (OutputStream out = Files.newOutputStream(path)) {
            keyStore.store(out, PASSWORD.toCharArray());
        }
        return path;
    }

    /**
     * Populate {@code conf} with the server-side {@code security.ssl.*} transport options: TLS
     * enabled for the {@link #TLS_LISTENER} listener, a keystore (and, when {@code trustStore !=
     * null}, a truststore — needed for mTLS listeners). Mark the listener as requiring a client
     * certificate with {@link #setMutualTlsProtocolMap}.
     */
    public static void setServerSslConfig(Configuration conf, Path keyStore, Path trustStore) {
        conf.setString(ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key(), TLS_LISTENER);
        conf.setString(ConfigOptions.SERVER_SSL_KEYSTORE_PATH.key(), keyStore.toString());
        conf.setString(ConfigOptions.SERVER_SSL_KEYSTORE_PASSWORD.key(), PASSWORD);
        if (trustStore != null) {
            conf.setString(ConfigOptions.SERVER_SSL_TRUSTSTORE_PATH.key(), trustStore.toString());
            conf.setString(ConfigOptions.SERVER_SSL_TRUSTSTORE_PASSWORD.key(), PASSWORD);
        }
    }

    /**
     * Make {@link #TLS_LISTENER} an {@code mTLS} listener via {@code security.protocol.map}, i.e.
     * one that requires a client certificate.
     */
    public static void setMutualTlsProtocolMap(Configuration conf) {
        conf.setString(ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(), TLS_LISTENER + ":mTLS");
    }

    /**
     * Populate {@code conf} with the client-side {@code client.security.ssl.*} options for a TLS
     * truststore (and, when {@code keyStore != null}, a keystore for mutual TLS).
     */
    public static void setClientSslConfig(Configuration conf, Path trustStore, Path keyStore) {
        conf.setBoolean(ConfigOptions.CLIENT_SSL_ENABLED.key(), true);
        if (trustStore != null) {
            conf.setString(ConfigOptions.CLIENT_SSL_TRUSTSTORE_PATH.key(), trustStore.toString());
            conf.setString(ConfigOptions.CLIENT_SSL_TRUSTSTORE_PASSWORD.key(), PASSWORD);
        }
        if (keyStore != null) {
            conf.setString(ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key(), keyStore.toString());
            conf.setString(ConfigOptions.CLIENT_SSL_KEYSTORE_PASSWORD.key(), PASSWORD);
        }
    }

    /**
     * Populate {@code conf} with the server-side PEM options: TLS enabled for the {@link
     * #TLS_LISTENER} listener, a certificate and key and, when {@code ca != null}, a CA file.
     */
    public static void setServerPemConfig(Configuration conf, Path certificate, Path key, Path ca) {
        conf.setString(ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key(), TLS_LISTENER);
        conf.setString(ConfigOptions.SERVER_SSL_CERTIFICATE_PATH.key(), certificate.toString());
        conf.setString(ConfigOptions.SERVER_SSL_KEY_PATH.key(), key.toString());
        if (ca != null) {
            conf.setString(ConfigOptions.SERVER_SSL_CA_PATH.key(), ca.toString());
        }
    }

    /**
     * Populate {@code conf} with the client-side PEM options: TLS enabled, a CA file and, when
     * {@code certificate != null}, a certificate and key for mutual TLS.
     */
    public static void setClientPemConfig(Configuration conf, Path ca, Path certificate, Path key) {
        conf.setBoolean(ConfigOptions.CLIENT_SSL_ENABLED.key(), true);
        conf.setString(ConfigOptions.CLIENT_SSL_CA_PATH.key(), ca.toString());
        if (certificate != null) {
            conf.setString(ConfigOptions.CLIENT_SSL_CERTIFICATE_PATH.key(), certificate.toString());
            conf.setString(ConfigOptions.CLIENT_SSL_KEY_PATH.key(), key.toString());
        }
    }
}
