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

import org.apache.fluss.client.{Connection, ConnectionFactory}
import org.apache.fluss.client.admin.Admin
import org.apache.fluss.client.table.Table
import org.apache.fluss.client.table.scanner.log.LogScanner
import org.apache.fluss.config.{ConfigOptions, Configuration}
import org.apache.fluss.metadata.{TableDescriptor, TablePath}
import org.apache.fluss.row.InternalRow
import org.apache.fluss.server.testutils.FlussClusterExtension
import org.apache.fluss.spark.utils.FlussConnectionCache
import org.apache.fluss.testutils.TestTableNames
import org.apache.fluss.utils.IOUtils

import org.apache.spark.SparkConf
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.test.SharedSparkSession

import java.time.Duration

import scala.collection.JavaConverters._

class FlussSparkTestBase extends QueryTest with SharedSparkSession {

  protected val DEFAULT_CATALOG = "fluss_catalog"
  protected val DEFAULT_DATABASE = "fluss"

  protected var conn: Connection = _
  protected var admin: Admin = _

  private var tableNames = new TestTableNames()

  protected lazy val flussServer: FlussClusterExtension = flussClusterBuilder().build

  /** The builder of the Fluss cluster. */
  protected def flussClusterBuilder(): FlussClusterExtension.Builder =
    FlussClusterExtension.builder.setClusterConf(flussConf).setNumOfTabletServers(3)

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(s"spark.sql.catalog.$DEFAULT_CATALOG", classOf[SparkCatalog].getName)
      .set(s"spark.sql.catalog.$DEFAULT_CATALOG.bootstrap.servers", flussServer.getBootstrapServers)
      .set("spark.sql.defaultCatalog", DEFAULT_CATALOG)
      .set("spark.sql.extensions", classOf[FlussSparkSessionExtensions].getName)
  }

  override protected def beforeAll(): Unit = {
    flussServer.start()
    conn = ConnectionFactory.createConnection(flussServer.getClientConfig)
    admin = conn.getAdmin

    super.beforeAll()
    sql(s"USE $DEFAULT_DATABASE")
  }

  override protected def afterAll(): Unit = {
    try {
      super.afterAll()
    } finally {
      try {
        IOUtils.closeAll(
          admin,
          conn,
          () => FlussConnectionCache.clearIdleConnections(),
          () => flussServer.close())
      } finally {
        admin = null
        conn = null
      }
    }
  }

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    // ScalaTest reuses the suite instance, so each test needs a fresh naming scope.
    tableNames = new TestTableNames()
  }

  /** Returns a stable table name within the current test invocation. */
  protected def scopedTableName(name: String): String = tableNames.tableName(name)

  def createTablePath(tableName: String): TablePath = {
    TablePath.of(DEFAULT_DATABASE, tableName)
  }

  def createFlussTable(tablePath: TablePath, tableDescriptor: TableDescriptor): Unit = {
    admin.createTable(tablePath, tableDescriptor, true).get()
  }

  def loadFlussTable(tablePath: TablePath): Table = {
    conn.getTable(tablePath)
  }

  /**
   * Get row with change type from table and logScanner if provided.
   *
   * @return
   *   Tuple composed of [[org.apache.fluss.record.ChangeType]] and [[InternalRow]]
   */
  def getRowsWithChangeType(
      table: Table,
      logScannerOption: Option[LogScanner] = None): Array[(String, InternalRow)] = {
    val logScanner = logScannerOption match {
      case Some(ls) => ls
      case _ =>
        val ls = table.newScan().createLogScanner()
        (0 until table.getTableInfo.getNumBuckets).foreach(i => ls.subscribeFromBeginning(i))
        ls
    }
    // Poll in a loop to accumulate all available records. With async KV flush,
    // the high watermark may advance in stages, so a single poll may not
    // return all records that were written in the same client flush() call.
    // We keep polling until we have received at least some records and then
    // get an empty poll (indicating no more data), or until the deadline.
    val result = scala.collection.mutable.ArrayBuffer[(String, InternalRow)]()
    val deadline = System.currentTimeMillis() + 10000
    var hasReceivedAny = false
    var done = false
    while (!done && System.currentTimeMillis() < deadline) {
      val scanRecords = logScanner.poll(Duration.ofSeconds(1))
      val records = scanRecords
        .iterator()
        .asScala
        .map(record => (record.getChangeType.shortString(), record.getRow))
        .toArray
      if (records.nonEmpty) {
        hasReceivedAny = true
        result ++= records
      } else if (hasReceivedAny) {
        // We already received records and now got empty - all caught up.
        done = true
      }
      // else: no records received yet, keep polling (HW may not have advanced)
    }
    result.toArray
  }

  protected def flussConf: Configuration = {
    val conf = new Configuration
    conf.set(ConfigOptions.KV_SNAPSHOT_INTERVAL, Duration.ofSeconds(1))
    conf
  }
}
