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

import org.apache.fluss.exception.FlussRuntimeException;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Builds in-memory {@link KeyStore}s from the contents of PEM files.
 *
 * <p>The caller reads the files and passes their bytes, together with a description of each file
 * for error messages, e.g. {@code server key file at '<path>', configured by '<option>'}.
 */
final class PemReader {

    private static final String PKCS8_LABEL = "PRIVATE KEY";

    private static final Pattern PEM_BEGIN = Pattern.compile("-----BEGIN ([A-Z0-9 ]+)-----");

    private static final Pattern PKCS8_BLOCK =
            Pattern.compile(
                    "-----BEGIN " + PKCS8_LABEL + "-----(.*?)-----END " + PKCS8_LABEL + "-----",
                    Pattern.DOTALL);

    /**
     * The key algorithms tried on a PKCS#8 key.
     *
     * <p>PKCS#8 names the algorithm inside the key, but the JDK needs it to pick a {@link
     * KeyFactory}. RSA and EC cover the keys of cert-manager and of common certificate authorities.
     */
    private static final String[] KEY_ALGORITHMS = {"RSA", "EC"};

    /**
     * The type of the in-memory keystores.
     *
     * <p>The {@link KeyStore#getDefaultType()} is different for each JDK version. The {@code JKS}
     * stores the chain as it is on every JDK.
     */
    private static final String STORE_TYPE = "JKS";

    private PemReader() {}

    /**
     * Build a keystore from a PEM certificate chain and a PEM private key.
     *
     * <p>The key entry is protected by an empty password.
     */
    static KeyStore keyStore(
            byte[] certificateBytes,
            String certificateDescription,
            byte[] keyBytes,
            String keyDescription) {
        List<X509Certificate> chain = readCertificates(certificateBytes, certificateDescription);
        PrivateKey key = readPrivateKey(keyBytes, keyDescription);
        checkKeyMatchesCertificate(key, chain.get(0), certificateDescription, keyDescription);
        try {
            KeyStore keyStore = KeyStore.getInstance(STORE_TYPE);
            keyStore.load(null, null);
            keyStore.setKeyEntry("key", key, new char[0], chain.toArray(new Certificate[0]));
            return keyStore;
        } catch (GeneralSecurityException | IOException e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Failed to build a keystore from the %s and the %s.",
                            certificateDescription, keyDescription),
                    e);
        }
    }

    /** Build a truststore that trusts every certificate of a PEM file. */
    static KeyStore trustStore(byte[] bytes, String description) {
        List<X509Certificate> certificates = readCertificates(bytes, description);
        try {
            KeyStore trustStore = KeyStore.getInstance(STORE_TYPE);
            trustStore.load(null, null);
            for (int i = 0; i < certificates.size(); i++) {
                trustStore.setCertificateEntry("ca-" + i, certificates.get(i));
            }
            return trustStore;
        } catch (GeneralSecurityException | IOException e) {
            throw new FlussRuntimeException(
                    String.format("Failed to build a truststore from the %s.", description), e);
        }
    }

    private static List<X509Certificate> readCertificates(byte[] bytes, String description) {
        List<X509Certificate> certificates = new ArrayList<>();
        try {
            for (Certificate certificate :
                    CertificateFactory.getInstance("X.509")
                            .generateCertificates(new ByteArrayInputStream(bytes))) {
                certificates.add((X509Certificate) certificate);
            }
        } catch (CertificateException e) {
            throw new FlussRuntimeException(
                    String.format("Failed to read the %s, as PEM certificates.", description), e);
        }
        if (certificates.isEmpty()) {
            throw new FlussRuntimeException(
                    String.format("The %s, holds no certificate.", description));
        }
        return certificates;
    }

    private static PrivateKey readPrivateKey(byte[] bytes, String description) {
        String pem = new String(bytes, StandardCharsets.US_ASCII);
        List<String> keyLabels = new ArrayList<>();
        Matcher begin = PEM_BEGIN.matcher(pem);
        while (begin.find()) {
            if (begin.group(1).endsWith(PKCS8_LABEL)) {
                keyLabels.add(begin.group(1));
            }
        }
        Matcher block = PKCS8_BLOCK.matcher(pem);
        if (keyLabels.size() != 1 || !keyLabels.get(0).equals(PKCS8_LABEL) || !block.find()) {
            throw new FlussRuntimeException(
                    String.format(
                            "The %s, holds %s. Only a single unencrypted PKCS#8 key (BEGIN "
                                    + "PRIVATE KEY) is supported. Convert the key with 'openssl "
                                    + "pkcs8 -topk8 -nocrypt -in <key> -out <new key>'. With "
                                    + "cert-manager, set 'privateKey.encoding: PKCS8' on the "
                                    + "Certificate.",
                            description, describeKeyBlocks(keyLabels)));
        }

        byte[] der;
        try {
            der = Base64.getMimeDecoder().decode(block.group(1));
        } catch (IllegalArgumentException e) {
            throw new FlussRuntimeException(
                    String.format(
                            "The PEM private key in the %s, is not valid Base64.", description),
                    e);
        }
        PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(der);
        for (String algorithm : KEY_ALGORITHMS) {
            try {
                return KeyFactory.getInstance(algorithm).generatePrivate(spec);
            } catch (InvalidKeySpecException e) {
                // not a key of this algorithm, try the next one.
            } catch (NoSuchAlgorithmException e) {
                // unreachable: every JDK provides RSA and EC key factories.
                throw new FlussRuntimeException("No " + algorithm + " key factory.", e);
            }
        }
        throw new FlussRuntimeException(
                String.format(
                        "The %s, holds no RSA or EC private key in PKCS#8 format.", description));
    }

    private static String describeKeyBlocks(List<String> keyLabels) {
        if (keyLabels.isEmpty()) {
            return "no PEM private key";
        }
        if (keyLabels.size() > 1) {
            return keyLabels.size() + " PEM private keys";
        }
        switch (keyLabels.get(0)) {
            case "RSA PRIVATE KEY":
                return "a PKCS#1 key (BEGIN RSA PRIVATE KEY)";
            case "EC PRIVATE KEY":
                return "a SEC1 key (BEGIN EC PRIVATE KEY)";
            case "ENCRYPTED PRIVATE KEY":
                return "an encrypted PKCS#8 key (BEGIN ENCRYPTED PRIVATE KEY)";
            default:
                return "an incomplete or unsupported key (BEGIN " + keyLabels.get(0) + ")";
        }
    }

    /**
     * Reject a private key that does not belong to the first certificate of the chain, by signing a
     * test value with the key and verifying it with the public key of the certificate.
     *
     * <p>A reload can read a new certificate file together with the old key file, when it runs
     * while the two files are replaced. The reload then fails, keeps the current context, and the
     * next check reads both files again.
     */
    private static void checkKeyMatchesCertificate(
            PrivateKey key,
            X509Certificate certificate,
            String certificateDescription,
            String keyDescription) {
        String algorithm = "EC".equals(key.getAlgorithm()) ? "SHA256withECDSA" : "SHA256withRSA";
        byte[] data = "fluss".getBytes(StandardCharsets.US_ASCII);
        Exception cause = null;
        boolean matches;
        try {
            Signature signer = Signature.getInstance(algorithm);
            signer.initSign(key);
            signer.update(data);
            byte[] signature = signer.sign();
            Signature verifier = Signature.getInstance(algorithm);
            verifier.initVerify(certificate.getPublicKey());
            verifier.update(data);
            matches = verifier.verify(signature);
        } catch (GeneralSecurityException e) {
            // For example an EC key with an RSA certificate: the verifier rejects the public key.
            cause = e;
            matches = false;
        }
        if (!matches) {
            throw new FlussRuntimeException(
                    String.format(
                            "The private key in the %s, does not belong to the first certificate "
                                    + "in the %s. The certificate file must start with the "
                                    + "certificate of this key.",
                            keyDescription, certificateDescription),
                    cause);
        }
    }
}
