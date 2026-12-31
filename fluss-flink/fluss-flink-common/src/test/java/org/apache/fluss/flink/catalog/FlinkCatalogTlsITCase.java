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

package org.apache.fluss.flink.catalog;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.AuthenticationException;
import org.apache.fluss.rpc.netty.ssl.TestSslUtils;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.util.SelfSignedCertificate;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.testutils.common.MultiVersionTest;
import org.apache.fluss.utils.FileUtils;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.test.util.AbstractTestBase;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.assertResultsIgnoreOrder;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.collectBatchRows;
import static org.apache.fluss.utils.ExceptionUtils.findThrowable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Checks that a Fluss catalog created with {@code client.security.*} options connects to a mutual
 * TLS (mTLS) listener, for catalog operations as well as for reading and writing.
 */
abstract class FlinkCatalogTlsITCase extends AbstractTestBase {

    private static final String LISTENERS = "FLUSS://localhost:0, CLIENT://localhost:0";

    private static final Path TEMP_DIR;
    private static final Path CLIENT_KEYSTORE;
    private static final Path TRUSTSTORE;

    @RegisterExtension static final FlussClusterExtension CLUSTER;

    static {
        try {
            TEMP_DIR = Files.createTempDirectory("fluss-flink-catalog-tls-itcase");
            // Without advertised listeners the servers register their bound IP address, and
            // hostname verification matches an IP address only against an IP SAN.
            KeyStore.PrivateKeyEntry serverCert =
                    TestSslUtils.generateCertificateWithSans("localhost", "127.0.0.1");
            SelfSignedCertificate clientCert = TestSslUtils.generateCertificate("flink");
            Path serverKeyStore =
                    TestSslUtils.createKeyStore(
                            TEMP_DIR,
                            "server.jks",
                            "JKS",
                            serverCert.getPrivateKey(),
                            serverCert.getCertificate());
            CLIENT_KEYSTORE = TestSslUtils.createKeyStore(TEMP_DIR, "client.jks", clientCert);
            TRUSTSTORE =
                    TestSslUtils.createTrustStore(
                            TEMP_DIR,
                            "truststore.jks",
                            "JKS",
                            serverCert.getCertificate(),
                            clientCert.cert());

            // Only the CLIENT listener uses mTLS. The internal FLUSS listener stays plaintext.
            Configuration conf = new Configuration();
            TestSslUtils.setServerSslConfig(conf, serverKeyStore, TRUSTSTORE);
            TestSslUtils.setMutualTlsProtocolMap(conf);
            CLUSTER =
                    FlussClusterExtension.builder()
                            .setNumOfTabletServers(1)
                            .setCoordinatorServerListeners(LISTENERS)
                            .setTabletServerListeners(LISTENERS)
                            .setClusterConf(conf)
                            .build();
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final TestTableNames tableNames = new TestTableNames();

    private TableEnvironment tEnv;
    private String bootstrapServers;

    @AfterAll
    static void afterAll() {
        FileUtils.deleteDirectoryQuietly(TEMP_DIR.toFile());
    }

    @BeforeEach
    void before() {
        tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        bootstrapServers =
                String.join(
                        ",",
                        CLUSTER.getClientConfig("CLIENT").get(ConfigOptions.BOOTSTRAP_SERVERS));
    }

    @Test
    @MultiVersionTest
    void testCatalogReadsAndWritesOverMutualTls() throws Exception {
        useMutualTlsCatalog();

        String table = tableNames.tableName("tls_table");
        tEnv.executeSql(String.format("CREATE TABLE %s (id INT, name STRING)", table)).await();
        tEnv.executeSql(String.format("INSERT INTO %s VALUES (1, 'a'), (2, 'b'), (3, 'c')", table))
                .await();
        // The order in which parallel sink subtasks write the rows is not fixed.
        assertResultsIgnoreOrder(
                tEnv.executeSql(String.format("SELECT * FROM %s", table)).collect(),
                Arrays.asList("+I[1, a]", "+I[2, b]", "+I[3, c]"),
                true);
    }

    @Test
    void testVirtualTablesOverMutualTls() throws Exception {
        useMutualTlsCatalog();

        String table = tableNames.tableName("tls_pk_table");
        tEnv.executeSql(
                        String.format(
                                "CREATE TABLE %s (id INT PRIMARY KEY NOT ENFORCED, name STRING)"
                                        + " WITH ('bucket.num' = '1')",
                                table))
                .await();
        tEnv.executeSql(String.format("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", table)).await();

        // Each virtual table gets the security options from its own catalog method.
        assertResultsIgnoreOrder(
                tEnv.executeSql(
                                String.format(
                                        "SELECT _change_type, id, name FROM %s%s",
                                        table, FlinkCatalog.CHANGELOG_TABLE_SUFFIX))
                        .collect(),
                Arrays.asList("+I[insert, 1, a]", "+I[insert, 2, b]"),
                true);
        assertResultsIgnoreOrder(
                tEnv.executeSql(
                                String.format(
                                        "SELECT _change_type, after.id, after.name FROM %s%s",
                                        table, FlinkCatalog.BINLOG_TABLE_SUFFIX))
                        .collect(),
                Arrays.asList("+I[insert, 1, a]", "+I[insert, 2, b]"),
                true);
        assertThat(
                        collectBatchRows(
                                tEnv.executeSql(
                                                String.format(
                                                        "SELECT bucket_id FROM %s%s",
                                                        table, FlinkCatalog.BUCKETS_TABLE_SUFFIX))
                                        .collect()))
                .containsExactly("+I[0]");
    }

    @Test
    void testClientWithoutCertificateIsRejected() {
        // client.security.protocol=mTLS requires a keystore, so this client keeps the default
        // protocol and only sets up TLS, without a certificate.
        String ddl = createCatalogDdl("no_cert_catalog", tlsOptions());
        assertThatThrownBy(() -> tEnv.executeSql(ddl))
                // A client that sent plaintext is rejected with an AuthenticationException as
                // well, so the message tells the two apart.
                .satisfies(
                        e ->
                                assertThat(findThrowable(e, AuthenticationException.class))
                                        .hasValueSatisfying(
                                                cause ->
                                                        assertThat(cause)
                                                                .hasMessageContaining(
                                                                        "TLS handshake")));
    }

    private void useMutualTlsCatalog() {
        Map<String, String> options = tlsOptions();
        options.put(ConfigOptions.CLIENT_SECURITY_PROTOCOL.key(), "mTLS");
        options.put(ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key(), CLIENT_KEYSTORE.toString());
        options.put(ConfigOptions.CLIENT_SSL_KEYSTORE_PASSWORD.key(), TestSslUtils.PASSWORD);
        tEnv.executeSql(createCatalogDdl("mtls_catalog", options));
        tEnv.executeSql("USE CATALOG mtls_catalog");
    }

    /** The catalog options for TLS without a client keystore. */
    private static Map<String, String> tlsOptions() {
        Map<String, String> options = new LinkedHashMap<>();
        options.put(ConfigOptions.CLIENT_SSL_ENABLED.key(), "true");
        options.put(ConfigOptions.CLIENT_SSL_TRUSTSTORE_PATH.key(), TRUSTSTORE.toString());
        options.put(ConfigOptions.CLIENT_SSL_TRUSTSTORE_PASSWORD.key(), TestSslUtils.PASSWORD);
        return options;
    }

    private String createCatalogDdl(String catalogName, Map<String, String> options) {
        StringBuilder ddl =
                new StringBuilder(
                        String.format(
                                "CREATE CATALOG %s WITH ('type' = 'fluss', '%s' = '%s'",
                                catalogName,
                                ConfigOptions.BOOTSTRAP_SERVERS.key(),
                                bootstrapServers));
        for (Map.Entry<String, String> option : options.entrySet()) {
            ddl.append(String.format(", '%s' = '%s'", option.getKey(), option.getValue()));
        }
        return ddl.append(")").toString();
    }
}
