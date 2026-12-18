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

package org.apache.fluss.spark

import org.apache.fluss.config.{ConfigOptions, Configuration}
import org.apache.fluss.exception.AuthenticationException
import org.apache.fluss.rpc.netty.ssl.TestSslUtils
import org.apache.fluss.server.testutils.FlussClusterExtension
import org.apache.fluss.utils.ExceptionUtils.findThrowable
import org.apache.fluss.utils.FileUtils

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.streaming.StreamTest
import org.assertj.core.api.Assertions.assertThat

import java.nio.file.{Files, Path}

import scala.collection.JavaConverters._

/**
 * Checks that a Spark catalog configured with `client.security.*` options connects to a mutual TLS
 * (mTLS) listener, for DDL, batch writes and reads, and streaming reads.
 */
class SparkCatalogTlsTest extends FlussSparkTestBase with StreamTest {
  private val listeners = "FLUSS://localhost:0, CLIENT://localhost:0"

  private val tempDir: Path = Files.createTempDirectory("fluss-spark-catalog-tls-test")
  private val serverCert = TestSslUtils.generateCertificateWithSans("localhost", "127.0.0.1")
  private val clientCert = TestSslUtils.generateCertificate("spark")
  private val serverKeyStore: Path = TestSslUtils.createKeyStore(
    tempDir,
    "server.jks",
    "JKS",
    serverCert.getPrivateKey,
    serverCert.getCertificate)
  private val clientKeyStore: Path = TestSslUtils.createKeyStore(tempDir, "client.jks", clientCert)
  private val trustStore: Path = TestSslUtils.createTrustStore(
    tempDir,
    "truststore.jks",
    "JKS",
    serverCert.getCertificate,
    clientCert.cert())

  /** The catalog options for TLS without a client keystore. */
  private val tlsOptions: Map[String, String] = Map(
    ConfigOptions.CLIENT_SSL_ENABLED.key() -> "true",
    ConfigOptions.CLIENT_SSL_TRUSTSTORE_PATH.key() -> trustStore.toString,
    ConfigOptions.CLIENT_SSL_TRUSTSTORE_PASSWORD.key() -> TestSslUtils.PASSWORD
  )

  override protected def flussConf: Configuration = {
    val conf = super.flussConf
    TestSslUtils.setServerSslConfig(conf, serverKeyStore, trustStore)
    TestSslUtils.setMutualTlsProtocolMap(conf)
    conf
  }

  override protected def flussClusterBuilder(): FlussClusterExtension.Builder =
    super
      .flussClusterBuilder()
      .setCoordinatorServerListeners(listeners)
      .setTabletServerListeners(listeners)

  override protected def sparkConf: SparkConf = {
    val catalog = s"spark.sql.catalog.$DEFAULT_CATALOG"
    val conf = super.sparkConf
      .set(s"$catalog.${ConfigOptions.BOOTSTRAP_SERVERS.key()}", tlsBootstrapServers)
      .set(s"$catalog.${ConfigOptions.CLIENT_SECURITY_PROTOCOL.key()}", "mTLS")
      .set(s"$catalog.${ConfigOptions.CLIENT_SSL_KEYSTORE_PATH.key()}", clientKeyStore.toString)
      .set(s"$catalog.${ConfigOptions.CLIENT_SSL_KEYSTORE_PASSWORD.key()}", TestSslUtils.PASSWORD)
    tlsOptions.foreach { case (key, value) => conf.set(s"$catalog.$key", value) }
    conf
  }

  override def afterAll(): Unit = {
    try {
      super.afterAll()
    } finally {
      FileUtils.deleteDirectoryQuietly(tempDir.toFile)
    }
  }

  test("batch write and read over mTLS") {
    val logTable = scopedTableName("tls_log_table")
    val pkTable = scopedTableName("tls_pk_table")
    withTable(logTable, pkTable) {
      sql(s"CREATE TABLE $logTable (id int, name string)")
      sql(s"INSERT INTO $logTable VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      checkAnswer(sql(s"SELECT * FROM $logTable"), Row(1, "a") :: Row(2, "b") :: Row(3, "c") :: Nil)

      sql(s"""CREATE TABLE $pkTable (id int, name string) TBLPROPERTIES("primary.key" = "id")""")
      sql(s"INSERT INTO $pkTable VALUES (1, 'a'), (2, 'b')")
      sql(s"INSERT INTO $pkTable VALUES (1, 'c')")
      checkAnswer(sql(s"SELECT * FROM $pkTable"), Row(1, "c") :: Row(2, "b") :: Nil)
    }
  }

  test("streaming read over mTLS") {
    val table = scopedTableName("tls_stream_table")
    withTable(table) {
      sql(s"CREATE TABLE $table (id int, data string)")
      sql(s"INSERT INTO $table VALUES (1, 'a')")

      testStream(spark.readStream.options(Map("scan.startup.mode" -> "latest")).table(table))(
        ProcessAllAvailable(),
        CheckLastBatch(),
        Execute(_ => sql(s"INSERT INTO $table VALUES (2, 'b'), (3, 'c')")),
        ProcessAllAvailable(),
        CheckAnswer(Row(2, "b"), Row(3, "c"))
      )
    }
  }

  test("client without certificate is rejected") {
    // client.security.protocol=mTLS requires a keystore, so this catalog keeps the default
    // protocol and only sets up TLS, without a certificate.
    val catalog = "spark.sql.catalog.no_cert_catalog"
    val options = Map(
      catalog -> classOf[SparkCatalog].getName,
      s"$catalog.${ConfigOptions.BOOTSTRAP_SERVERS.key()}" -> tlsBootstrapServers) ++
      tlsOptions.map { case (key, value) => s"$catalog.$key" -> value }
    try {
      options.foreach { case (key, value) => spark.conf.set(key, value) }
      val e = intercept[Exception](sql("SHOW DATABASES IN no_cert_catalog").collect())
      val cause = findThrowable(e, classOf[AuthenticationException])
      assertThat(cause).isPresent
      assertThat(cause.get).hasMessageContaining("TLS handshake")
    } finally {
      options.keys.foreach(spark.conf.unset)
    }
  }

  private def tlsBootstrapServers: String =
    flussServer
      .getClientConfig(TestSslUtils.TLS_LISTENER)
      .get(ConfigOptions.BOOTSTRAP_SERVERS)
      .asScala
      .mkString(",")
}
