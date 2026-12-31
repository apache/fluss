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

package org.apache.fluss.client.security;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.netty.ssl.TestSslUtils;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.util.SelfSignedCertificate;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.utils.FileUtils;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;

import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Rotates the certificates of a cluster with mTLS listeners while a client keeps writing.
 *
 * <p>The servers present one server certificate on both listeners and connect to each other with an
 * internal client certificate. The truststore of servers and clients first trusts the old and the
 * new certificates. The rotation then replaces both keystores and removes the old certificates from
 * the truststore. The servers load the new files without a restart.
 */
class TlsCertificateRotationITCase {

    private static final String INTERNAL_LISTENER = "FLUSS";
    private static final String CLIENT_LISTENER = "CLIENT";
    private static final String LISTENERS =
            INTERNAL_LISTENER + "://localhost:0, " + CLIENT_LISTENER + "://localhost:0";
    private static final int ROWS_PER_BATCH = 10;

    private static final Path TEMP_DIR;
    private static final Path SERVER_KEYSTORE;
    private static final Path INTERNAL_KEYSTORE;
    private static final Path TRUSTSTORE;
    private static final Path ADMIN_KEYSTORE;

    // Without advertised listeners the servers register their bound IP address, and hostname
    // verification matches an IP address only against an IP SAN.
    private static final KeyStore.PrivateKeyEntry OLD_SERVER_CERT;
    private static final KeyStore.PrivateKeyEntry NEW_SERVER_CERT;
    private static final SelfSignedCertificate OLD_INTERNAL_CERT;
    private static final SelfSignedCertificate NEW_INTERNAL_CERT;
    private static final SelfSignedCertificate ADMIN_CERT;

    @RegisterExtension static final FlussClusterExtension CLUSTER;

    static {
        try {
            TEMP_DIR = Files.createTempDirectory("fluss-tls-rotation-itcase");
            OLD_SERVER_CERT = TestSslUtils.generateCertificateWithSans("localhost", "127.0.0.1");
            NEW_SERVER_CERT = TestSslUtils.generateCertificateWithSans("localhost", "127.0.0.1");
            OLD_INTERNAL_CERT = TestSslUtils.generateCertificate("fluss-server");
            NEW_INTERNAL_CERT = TestSslUtils.generateCertificate("fluss-server");
            ADMIN_CERT = TestSslUtils.generateCertificate("admin");

            SERVER_KEYSTORE = writeServerKeyStore(OLD_SERVER_CERT);
            INTERNAL_KEYSTORE =
                    TestSslUtils.createKeyStore(TEMP_DIR, "internal.jks", OLD_INTERNAL_CERT);
            ADMIN_KEYSTORE = TestSslUtils.createKeyStore(TEMP_DIR, "admin.jks", ADMIN_CERT);
            TRUSTSTORE =
                    TestSslUtils.createTrustStore(
                            TEMP_DIR,
                            "truststore.jks",
                            "JKS",
                            OLD_SERVER_CERT.getCertificate(),
                            NEW_SERVER_CERT.getCertificate(),
                            OLD_INTERNAL_CERT.cert(),
                            NEW_INTERNAL_CERT.cert(),
                            ADMIN_CERT.cert());

            Configuration conf = new Configuration();
            TestSslUtils.setServerSslConfig(conf, SERVER_KEYSTORE, TRUSTSTORE);
            conf.setString(
                    ConfigOptions.SERVER_SSL_ENABLED_LISTENERS.key(),
                    INTERNAL_LISTENER + "," + CLIENT_LISTENER);
            conf.setString(
                    ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(),
                    INTERNAL_LISTENER + ":mTLS," + CLIENT_LISTENER + ":mTLS");
            conf.set(ConfigOptions.SERVER_SSL_PRINCIPAL_MAPPING_RULES, "RULE:^CN=([^,]+)$/$1/");
            // the servers' own client, for requests between servers.
            TestSslUtils.setClientSslConfig(conf, TRUSTSTORE, INTERNAL_KEYSTORE);
            conf.set(ConfigOptions.CLIENT_SECURITY_PROTOCOL, "mTLS");
            conf.set(ConfigOptions.AUTHORIZER_ENABLED, true);
            conf.set(ConfigOptions.SUPER_USERS, "User:admin;User:fluss-server");
            conf.set(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 3);
            conf.set(ConfigOptions.SERVER_SSL_RELOAD_INTERVAL, Duration.ofSeconds(1));
            conf.set(ConfigOptions.CLIENT_SSL_RELOAD_INTERVAL, Duration.ofSeconds(1));
            CLUSTER =
                    FlussClusterExtension.builder()
                            .setNumOfTabletServers(3)
                            .setCoordinatorServerListeners(LISTENERS)
                            .setTabletServerListeners(LISTENERS)
                            .setClusterConf(conf)
                            .build();
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final TestTableNames tableNames = new TestTableNames();

    @AfterAll
    static void afterAll() {
        FileUtils.deleteDirectoryQuietly(TEMP_DIR.toFile());
    }

    @Test
    void testRotationWithoutRestart() throws Exception {
        TablePath path = tableNames.tablePath("tls_rotation", "log_table");
        try (Connection connection = connect(TRUSTSTORE);
                Admin admin = connection.getAdmin()) {
            admin.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
            admin.createTable(
                            path,
                            TableDescriptor.builder().schema(DATA1_SCHEMA).distributedBy(1).build(),
                            false)
                    .get();
            try (Table table = connection.getTable(path)) {
                TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
                CLUSTER.waitUntilAllReplicaReady(bucket);
                AppendWriter writer = table.newAppend().createWriter();
                appendBatch(writer, 0);

                writeServerKeyStore(NEW_SERVER_CERT);
                TestSslUtils.createKeyStore(TEMP_DIR, "internal.jks", NEW_INTERNAL_CERT);
                TestSslUtils.createTrustStore(
                        TEMP_DIR,
                        "truststore.jks",
                        "JKS",
                        NEW_SERVER_CERT.getCertificate(),
                        NEW_INTERNAL_CERT.cert(),
                        ADMIN_CERT.cert());

                // Open connections keep their TLS session, so the client keeps writing.
                appendBatch(writer, 1);

                // A new client that trusts only the new server certificate connects once the
                // servers have loaded it.
                Path newTrustStore =
                        TestSslUtils.createTrustStore(
                                TEMP_DIR,
                                "new-truststore.jks",
                                "JKS",
                                NEW_SERVER_CERT.getCertificate());
                retry(
                        Duration.ofMinutes(1),
                        () ->
                                assertThatCode(
                                                () -> {
                                                    try (Connection probe = connect(newTrustStore);
                                                            Admin probeAdmin = probe.getAdmin()) {
                                                        probeAdmin.listDatabases().get();
                                                    }
                                                })
                                        .doesNotThrowAnyException());

                // The restarted server trusts only the new certificates. The other servers
                // connect to it with new connections, so replication to it works only if they
                // reloaded their internal client certificate and their server certificate.
                int leader = CLUSTER.waitAndGetLeader(bucket);
                int follower = (leader + 1) % 3;
                CLUSTER.restartTabletServer(follower, new Configuration());
                appendBatch(writer, 2);

                Replica restarted = CLUSTER.waitAndGetFollowerReplica(bucket, follower);
                retry(
                        Duration.ofMinutes(1),
                        () ->
                                assertThat(restarted.getLocalLogEndOffset())
                                        .isEqualTo(3 * ROWS_PER_BATCH));
            }
        }
    }

    private static Path writeServerKeyStore(KeyStore.PrivateKeyEntry cert) throws Exception {
        return TestSslUtils.createKeyStore(
                TEMP_DIR, "server.jks", "JKS", cert.getPrivateKey(), cert.getCertificate());
    }

    private static void appendBatch(AppendWriter writer, int batch) {
        for (int i = 0; i < ROWS_PER_BATCH; i++) {
            int id = batch * ROWS_PER_BATCH + i;
            writer.append(row(id, "value-" + id));
        }
        writer.flush();
    }

    /** A client connection to the client listener, as admin, trusting {@code trustStore}. */
    private static Connection connect(Path trustStore) {
        Configuration conf = CLUSTER.getClientConfig(CLIENT_LISTENER);
        conf.setString(ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key(), ADMIN_KEYSTORE.toString());
        conf.setString(ConfigOptions.CLIENT_SSL_TRUSTSTORE_PATH.key(), trustStore.toString());
        return ConnectionFactory.createConnection(conf);
    }
}
