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

import org.apache.fluss.client.initializer.{BucketOffsetsRetrieverImpl, OffsetsInitializer}
import org.apache.fluss.client.table.scanner.ScanRecord
import org.apache.fluss.client.table.scanner.log.ScanRecords
import org.apache.fluss.client.table.writer.UpsertWriter
import org.apache.fluss.config.{ConfigOptions, Configuration}
import org.apache.fluss.exception.FetchException
import org.apache.fluss.metadata.{TableBucket, TableBucketSnapshot, TablePath}
import org.apache.fluss.record.ChangeType
import org.apache.fluss.row.GenericRow
import org.apache.fluss.spark.read.{FlussMetrics, FlussScan, FlussTimeRange, FlussUpsertInputPartition, FlussUpsertPartitionReader, FlussUpsertScan}

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.{FilterExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2ScanRelation}
import org.assertj.core.api.Assertions.assertThat

import java.util.Collections

import scala.collection.JavaConverters._
import scala.concurrent.Await
import scala.concurrent.duration._

/** This test case is used to verify the correctness of primary key table read. */
class SparkPrimaryKeyTableReadTest extends FlussSparkTestBase {

  private def testTableName: String = scopedTableName("t")

  /**
   * Do not set [[ConfigOptions.KV_SNAPSHOT_INTERVAL]] here, we want to control the snapshot trigger
   * by manually.
   */
  override def flussConf: Configuration = {
    new Configuration()
  }

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    sql(
      s"set ${SparkFlussConf.SPARK_FLUSS_CONF_PREFIX}${SparkFlussConf.SCAN_START_UP_MODE.key()}=full")
    sql(
      s"set ${SparkFlussConf.SPARK_FLUSS_CONF_PREFIX}${SparkFlussConf.READ_OPTIMIZED_OPTION.key()}=false")
  }

  private val logBucket = new TableBucket(1L, 2L, 0)
  private val logPartition =
    FlussUpsertInputPartition(logBucket, TableBucketSnapshot.NO_SNAPSHOT_ID, 0L, 5L)

  private def logRecord(offset: Long): ScanRecord =
    new ScanRecord(offset, offset * 10, ChangeType.INSERT, GenericRow.of(Long.box(offset)))

  private def logBatch(consumed: Long, rows: ScanRecord*): ScanRecords =
    new ScanRecords(
      Collections.singletonMap(logBucket, rows.asJava),
      Collections.singletonMap[TableBucket, java.lang.Long](logBucket, consumed))

  test("Spark Read: primary key scan waits through timeouts and partial progress") {
    val polls =
      Iterator(ScanRecords.EMPTY, logBatch(1), logBatch(2), logBatch(4, logRecord(2)), logBatch(5))
    val rows = FlussUpsertPartitionReader.collectLogRecords(logPartition, () => polls.next())
    assert(rows.toList == List(logRecord(2)))
    assert(!polls.hasNext)
  }

  test("Spark Read: primary key scan excludes rows at and beyond the stopping offset") {
    val polls = Iterator(logBatch(7, logRecord(0), logRecord(3), logRecord(5), logRecord(6)))
    val rows = FlussUpsertPartitionReader.collectLogRecords(logPartition, () => polls.next())
    assert(rows.toList == List(logRecord(0), logRecord(3)))
  }

  test("Spark Read: primary key scan applies the time window before finishing on an empty batch") {
    val polls = Iterator(logBatch(5, logRecord(0), logRecord(1), logRecord(2)))
    val window = logPartition.copy(timeRange = Some(FlussTimeRange(10, 30)))
    val rows = FlussUpsertPartitionReader.collectLogRecords(window, () => polls.next())
    assert(rows.toList == List(logRecord(1), logRecord(2)))
  }

  test("Spark Read: primary key scan finishes on empty log batches") {
    withTable(testTableName) {
      val path = createTablePath(testTableName)
      sql(s"""
             |CREATE TABLE $testTableName (id INT, v INT)
             |TBLPROPERTIES("primary.key" = "id", "bucket.num" = 1)
             |""".stripMargin)
      val table = loadFlussTable(path)
      try {
        val writer = table.newUpsert().createWriter()
        def deleteMissingKey(): Unit = {
          writer.delete(GenericRow.of(Int.box(99), null)).get()
          writer.flush()
        }

        def readRows(): Seq[Row] = {
          val result = sql(s"SELECT * FROM $testTableName").rdd.collectAsync()
          try {
            Await.result(result, 30.seconds).sortBy(_.getInt(0))
          } finally {
            if (!result.isCompleted) {
              result.cancel()
            }
          }
        }

        // A missing-key delete advances the log without producing a row. No more writes
        // will unblock the scan while it waits for the last offset.
        deleteMissingKey()
        assert(genInputPartition(path, null).head.logStoppingOffset == 1L)
        assert(readRows().isEmpty)

        writer.upsert(GenericRow.of(Int.box(1), Int.box(10))).get()
        writer.flush()
        flussServer.triggerAndWaitSnapshot(path)

        writer.upsert(GenericRow.of(Int.box(2), Int.box(20))).get()
        deleteMissingKey()
        writer.upsert(GenericRow.of(Int.box(3), Int.box(30))).get()
        deleteMissingKey()
        deleteMissingKey()
        val partition = genInputPartition(path, null).head
        assert(hasSnapshotData(partition) && hasLogChanges(partition))
        assert(readRows() == Seq(Row(1, 10), Row(2, 20), Row(3, 30)))
      } finally {
        table.close()
      }
    }
  }

  test("Spark Read: missing log history fails a planned primary key scan") {
    withTable(testTableName) {
      val path = createTablePath(testTableName)
      sql(s"""
             |CREATE TABLE $testTableName (id INT, v INT)
             |TBLPROPERTIES("primary.key" = "id", "bucket.num" = 1)
             |""".stripMargin)
      sql(s"INSERT INTO $testTableName VALUES (1, 10)")
      flussServer.triggerAndWaitSnapshot(path)
      sql(s"INSERT INTO $testTableName VALUES (2, 20)")
      val partition = genInputPartition(path, null).head
      assert(hasSnapshotData(partition) && hasLogChanges(partition))
      flussServer
        .waitAndGetLeaderReplica(partition.tableBucket)
        .truncateFullyAndStartAt(partition.logStoppingOffset)

      val error = intercept[FetchException] {
        new FlussUpsertPartitionReader(
          path,
          Array(0, 1),
          None,
          partition,
          flussServer.getClientConfig)
          .close()
      }
      assertThat(error).hasMessageContaining(
        s"fetching offset ${partition.logStartingOffset} is out of range")
    }
  }

  test("Spark Read: primary key table") {
    withTable(testTableName) {
      val tablePath = createTablePath(testTableName)
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (orderId BIGINT, itemId BIGINT, amount INT, address STRING)
             |TBLPROPERTIES("primary.key" = "orderId", "bucket.num" = 1)
             |""".stripMargin)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(600L, 21L, 601, "addr1"), (700L, 22L, 602, "addr2"),
             |(800L, 23L, 603, "addr3"), (900L, 24L, 604, "addr4"),
             |(1000L, 25L, 605, "addr5")
             |""".stripMargin)

      var inputPartitions = genInputPartition(tablePath, null)
      // Data is only stored in log.
      assertThat(inputPartitions.exists(hasSnapshotData)).isEqualTo(false)
      assertThat(inputPartitions.forall(hasLogChanges)).isEqualTo(true)
      // Read data from log scanner.
      checkAnswer(
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName ORDER BY orderId"),
        Row(600L, 21L, 601, "addr1") ::
          Row(700L, 22L, 602, "addr2") ::
          Row(800L, 23L, 603, "addr3") ::
          Row(900L, 24L, 604, "addr4") ::
          Row(1000L, 25L, 605, "addr5") :: Nil
      )

      // Trigger snapshot.
      flussServer.triggerAndWaitSnapshot(tablePath)
      inputPartitions = genInputPartition(tablePath, null)
      assertThat(inputPartitions.forall(hasSnapshotData)).isEqualTo(true)
      checkAnswer(
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName ORDER BY orderId"),
        Row(600L, 21L, 601, "addr1") ::
          Row(700L, 22L, 602, "addr2") ::
          Row(800L, 23L, 603, "addr3") ::
          Row(900L, 24L, 604, "addr4") ::
          Row(1000L, 25L, 605, "addr5") :: Nil
      )

      // Upsert.
      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(700L, 220L, 602, "addr2"),
             |(900L, 240L, 604, "addr4"),
             |(1100L, 260L, 606, "addr6")
             |""".stripMargin)

      inputPartitions = genInputPartition(tablePath, null)
      // Data is stored in both snapshot and log.
      assertThat(inputPartitions.exists(hasSnapshotData)).isEqualTo(true)
      assertThat(inputPartitions.exists(hasLogChanges)).isEqualTo(true)
      checkAnswer(
        sql(s"""
               |SELECT orderId, itemId, address FROM $DEFAULT_DATABASE.$testTableName
               |WHERE amount <= 603 ORDER BY orderId""".stripMargin),
        Row(600L, 21L, "addr1") ::
          Row(700L, 220L, "addr2") ::
          Row(800L, 23L, "addr3") ::
          Nil
      )
      withSQLConf(
        s"${SparkFlussConf.SPARK_FLUSS_CONF_PREFIX}${SparkFlussConf.READ_OPTIMIZED_OPTION.key()}" -> "true") {
        checkAnswer(
          sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName ORDER BY orderId"),
          Row(600L, 21L, 601, "addr1") ::
            Row(700L, 22L, 602, "addr2") ::
            Row(800L, 23L, 603, "addr3") ::
            Row(900L, 24L, 604, "addr4") ::
            Row(1000L, 25L, 605, "addr5") :: Nil
        )
      }

      // Trigger snapshot.
      flussServer.triggerAndWaitSnapshot(tablePath)
      checkAnswer(
        sql(s"""
               |SELECT orderId, itemId, address FROM $DEFAULT_DATABASE.$testTableName
               |WHERE amount <= 603 ORDER BY orderId""".stripMargin),
        Row(600L, 21L, "addr1") ::
          Row(700L, 220L, "addr2") ::
          Row(800L, 23L, "addr3") ::
          Nil
      )
    }
  }

  test("full scan excludes a snapshot row updated and then deleted") {
    withOrdersSnapshot {
      (tableName, writer) =>
        writer.upsert(GenericRow.of(Int.box(1), Int.box(11))).get()
        writer.delete(GenericRow.of(Int.box(1), null)).get()
        writer.flush()

        checkAnswer(sql(s"SELECT id, amount FROM $tableName"), Row(2, 20) :: Nil)
    }
  }

  test("full scan returns only the new value for a key reinserted in a later log batch") {
    withOrdersSnapshot {
      (tableName, writer) =>
        writer.delete(GenericRow.of(Int.box(1), null)).get()
        writer.delete(GenericRow.of(Int.box(2), null)).get()
        writer.flush()

        writer.upsert(GenericRow.of(Int.box(1), Int.box(12))).get()
        writer.flush()

        checkAnswer(sql(s"SELECT id, amount FROM $tableName"), Row(1, 12) :: Nil)
    }
  }

  private def withOrdersSnapshot(body: (String, UpsertWriter) => Unit): Unit = {
    val tableName = scopedTableName("orders")
    withTable(tableName) {
      val tablePath = createTablePath(tableName)
      sql(s"""
             |CREATE TABLE $tableName (id INT, amount INT)
             |TBLPROPERTIES ('primary.key' = 'id', 'bucket.num' = '1')
             |""".stripMargin)
      sql(s"INSERT INTO $tableName VALUES (1, 10), (2, 20)")
      flussServer.triggerAndWaitSnapshot(tablePath)

      val table = loadFlussTable(tablePath)
      try {
        body(tableName, table.newUpsert().createWriter())
      } finally {
        table.close()
      }
    }
  }

  test("Spark Read: partitioned primary key table") {
    withTable(testTableName) {
      val tablePath = createTablePath(testTableName)
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (orderId BIGINT, itemId BIGINT, amount INT, address STRING, dt STRING)
             |PARTITIONED BY (dt)
             |TBLPROPERTIES("primary.key" = "orderId,dt", "bucket.num" = 1)
             |""".stripMargin)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(600L, 21L, 601, "addr1", "2026-01-01"), (700L, 22L, 602, "addr2", "2026-01-01"),
             |(800L, 23L, 603, "addr3", "2026-01-02"), (900L, 24L, 604, "addr4", "2026-01-02"),
             |(1000L, 25L, 605, "addr5", "2026-01-03")
             |""".stripMargin)

      var inputPartitions = admin.listPartitionInfos(tablePath).get().asScala.flatMap {
        p => genInputPartition(tablePath, p.getPartitionName)
      }
      // Data is only in log.
      assertThat(inputPartitions.exists(hasSnapshotData)).isEqualTo(false)
      assertThat(inputPartitions.forall(hasLogChanges)).isEqualTo(true)
      checkAnswer(
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName ORDER BY orderId"),
        Row(600L, 21L, 601, "addr1", "2026-01-01") ::
          Row(700L, 22L, 602, "addr2", "2026-01-01") ::
          Row(800L, 23L, 603, "addr3", "2026-01-02") ::
          Row(900L, 24L, 604, "addr4", "2026-01-02") ::
          Row(1000L, 25L, 605, "addr5", "2026-01-03") ::
          Nil
      )

      // Trigger snapshot.
      flussServer.triggerAndWaitSnapshot(tablePath)
      var inputPartition0 = genInputPartition(tablePath, "2026-01-01").head
      assertThat(hasSnapshotData(inputPartition0)).isEqualTo(true)
      checkAnswer(
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName ORDER BY orderId"),
        Row(600L, 21L, 601, "addr1", "2026-01-01") ::
          Row(700L, 22L, 602, "addr2", "2026-01-01") ::
          Row(800L, 23L, 603, "addr3", "2026-01-02") ::
          Row(900L, 24L, 604, "addr4", "2026-01-02") ::
          Row(1000L, 25L, 605, "addr5", "2026-01-03") ::
          Nil
      )

      // Upsert.
      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(700L, 220L, 602, "addr2_updated", "2026-01-01"),
             |(900L, 240L, 604, "addr4_updated", "2026-01-02"),
             |(1100L, 260L, 606, "addr6", "2026-01-03")
             |""".stripMargin)

      inputPartition0 = genInputPartition(tablePath, "2026-01-01").head
      // Data(2026-01-01, bucketId=0) is stored in both snapshot and log.
      assertThat(hasSnapshotData(inputPartition0)).isEqualTo(true)
      assertThat(hasLogChanges(inputPartition0)).isEqualTo(true)
      // Read with partition filter
      checkAnswer(
        sql(s"""
               |SELECT * FROM $DEFAULT_DATABASE.$testTableName
               |WHERE dt = '2026-01-01'
               |ORDER BY orderId""".stripMargin),
        Row(600L, 21L, 601, "addr1", "2026-01-01") ::
          Row(700L, 220L, 602, "addr2_updated", "2026-01-01") ::
          Nil
      )

      // Trigger a bucket snapshot.
      flussServer.triggerAndWaitSnapshot(inputPartition0.tableBucket)
      checkAnswer(
        sql(s"""
               |SELECT * FROM $DEFAULT_DATABASE.$testTableName
               |WHERE dt = '2026-01-01'
               |ORDER BY orderId""".stripMargin),
        Row(600L, 21L, 601, "addr1", "2026-01-01") ::
          Row(700L, 220L, 602, "addr2_updated", "2026-01-01") ::
          Nil
      )

      // Trigger snapshot.
      flussServer.triggerAndWaitSnapshot(tablePath)
      inputPartitions = admin.listPartitionInfos(tablePath).get().asScala.flatMap {
        p => genInputPartition(tablePath, p.getPartitionName)
      }
      assertThat(inputPartitions.forall(hasSnapshotData)).isEqualTo(true)
      // Read with multiple partition filters
      checkAnswer(
        sql(
          s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE dt IN ('2026-01-01', '2026-01-02') ORDER BY orderId"),
        Row(600L, 21L, 601, "addr1", "2026-01-01") ::
          Row(700L, 220L, 602, "addr2_updated", "2026-01-01") ::
          Row(800L, 23L, 603, "addr3", "2026-01-02") ::
          Row(900L, 240L, 604, "addr4_updated", "2026-01-02") ::
          Nil
      )
    }
  }

  test("Spark Read: primary key table with random project") {
    withTable(testTableName) {
      sql(
        s"CREATE TABLE $testTableName (id int, name string, pk int, pk2 string) TBLPROPERTIES('primary.key'='pk,pk2')")
      flussServer.waitUntilTableReady(createTablePath(testTableName))
      checkAnswer(sql(s"SELECT * FROM $testTableName"), Nil)
      sql(s"INSERT INTO $testTableName VALUES (1, 'a', 10, 'x'), (2, 'b', 20, 'y')")
      checkAnswer(
        sql(s"SELECT * FROM $testTableName ORDER BY id"),
        Row(1, "a", 10, "x") :: Row(2, "b", 20, "y") :: Nil)
      checkAnswer(
        sql(s"SELECT pk, id FROM $testTableName ORDER BY id"),
        Row(10, 1) :: Row(20, 2) :: Nil)
    }
  }

  test("Spark Read: primary key table projection with type-dependent columns") {
    withTable(testTableName) {
      val tablePath = createTablePath(testTableName)
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (
             |pk INT,
             |ts TIMESTAMP,
             |name STRING,
             |arr ARRAY<INT>,
             |struct_col STRUCT<col1: INT, col2: STRING>,
             |ts_ltz TIMESTAMP_LTZ
             |) TBLPROPERTIES("primary.key" = "pk", "bucket.num" = 1)
             |""".stripMargin)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(1, TIMESTAMP "2026-01-01 12:00:00", "a", ARRAY(1, 2), STRUCT(10, 'x'),
             | TIMESTAMP "2026-01-01 12:00:00"),
             |(2, TIMESTAMP "2026-01-02 12:00:00", "b", ARRAY(3, 4), STRUCT(20, 'y'),
             | TIMESTAMP "2026-01-02 12:00:00")
             |""".stripMargin)

      // Log-only: projection reorders type-dependent columns (PK not in projection)
      checkAnswer(
        sql(s"SELECT arr, ts, struct_col FROM $DEFAULT_DATABASE.$testTableName ORDER BY ts"),
        Row(Seq(1, 2), java.sql.Timestamp.valueOf("2026-01-01 12:00:00"), Row(10, "x")) ::
          Row(Seq(3, 4), java.sql.Timestamp.valueOf("2026-01-02 12:00:00"), Row(20, "y")) :: Nil
      )

      // Trigger snapshot, then test with snapshot + log merge
      flussServer.triggerAndWaitSnapshot(tablePath)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(1, TIMESTAMP "2026-03-01 12:00:00", "a_updated", ARRAY(10, 20), STRUCT(100, 'xx'),
             | TIMESTAMP "2026-03-01 12:00:00")
             |""".stripMargin)

      // Snapshot + log: projection with type-dependent columns at shifted ordinals
      checkAnswer(
        sql(s"SELECT ts_ltz, arr, name FROM $DEFAULT_DATABASE.$testTableName ORDER BY name"),
        Row(java.sql.Timestamp.valueOf("2026-03-01 12:00:00"), Seq(10, 20), "a_updated") ::
          Row(java.sql.Timestamp.valueOf("2026-01-02 12:00:00"), Seq(3, 4), "b") :: Nil
      )
    }
  }

  private def genInputPartition(
      tablePath: TablePath,
      partitionName: String): Array[FlussUpsertInputPartition] = {
    val kvSnapshots = if (partitionName == null) {
      admin.getLatestKvSnapshots(tablePath).get()
    } else {
      admin.getLatestKvSnapshots(tablePath, partitionName).get()
    }
    val bucketOffsetsRetriever = new BucketOffsetsRetrieverImpl(admin, tablePath)
    val latestOffsetsInitializer = OffsetsInitializer.latest()
    val tableId = kvSnapshots.getTableId
    val partitionId = kvSnapshots.getPartitionId
    val bucketIds = kvSnapshots.getBucketIds
    val bucketIdToLogOffset =
      latestOffsetsInitializer.getBucketOffsets(partitionName, bucketIds, bucketOffsetsRetriever)
    bucketIds.asScala.map {
      bucketId =>
        val tableBucket = new TableBucket(tableId, partitionId, bucketId)
        val snapshotId =
          kvSnapshots.getSnapshotId(bucketId).orElse(TableBucketSnapshot.NO_SNAPSHOT_ID)
        val logStartingOffset = kvSnapshots.getLogOffset(bucketId).orElse(-2L)
        val logEndingOffset = bucketIdToLogOffset.get(bucketId)

        FlussUpsertInputPartition(tableBucket, snapshotId, logStartingOffset, logEndingOffset)
    }.toArray
  }

  private def hasLogChanges(inputPartition: FlussUpsertInputPartition): Boolean = {
    inputPartition.logStoppingOffset > 0 && inputPartition.logStartingOffset < inputPartition.logStoppingOffset
  }

  private def hasSnapshotData(inputPartition: FlussUpsertInputPartition): Boolean = {
    inputPartition.snapshotId != TableBucketSnapshot.NO_SNAPSHOT_ID
  }

  test("Spark Read: primary key table scan metrics") {
    withTable(testTableName) {
      val tablePath = createTablePath(testTableName)
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (id INT, name STRING)
             |TBLPROPERTIES("primary.key" = "id", "bucket.num" = 1)
             |""".stripMargin)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES (1, 'a'), (2, 'b'), (3, 'c')
             |""".stripMargin)

      flussServer.triggerAndWaitSnapshot(tablePath)

      val df = sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName")

      // Verify scan description and supportedCustomMetrics before execution
      val scan = df.queryExecution.optimizedPlan
        .collectFirst { case r: DataSourceV2ScanRelation => r }
        .get
        .scan
        .asInstanceOf[FlussScan]

      assert(scan.description().contains("FlussScan"))
      assert(scan.description().contains("Upsert"))
      assert(scan.supportedCustomMetrics().exists(_.name() == FlussMetrics.NUM_ROWS_READ))

      // Execute the query to trigger metric accumulation
      df.collect()

      // Verify numRowsRead is accumulated in BatchScanExec after execution
      val batchScanExec = df.queryExecution.executedPlan.collectFirst {
        case b: BatchScanExec => b
      }.get

      val numRowsRead = batchScanExec.metrics(FlussMetrics.NUM_ROWS_READ).value
      assert(numRowsRead == 3L, s"Expected 3 rows read, got $numRowsRead")
    }
  }

  test("Spark Read: partition pushdown — equality on partition key (PK table)") {
    withPkPartitionedTable {
      val query =
        sql(
          s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE dt = '2026-01-01' ORDER BY orderId")
      checkAnswer(
        query,
        Row(600L, 21L, 601, "addr1", "2026-01-01") ::
          Row(700L, 22L, 602, "addr2", "2026-01-01") :: Nil)
      assert(partitionPredicate(query).isDefined)
    }
  }

  test("Spark Read: partition pushdown — IN on partition key (PK table)") {
    withPkPartitionedTable {
      val query = sql(s"""
                         |SELECT orderId, dt FROM $DEFAULT_DATABASE.$testTableName
                         |WHERE dt IN ('2026-01-01', '2026-01-03') ORDER BY orderId""".stripMargin)
      checkAnswer(
        query,
        Row(600L, "2026-01-01") ::
          Row(700L, "2026-01-01") ::
          Row(1000L, "2026-01-03") :: Nil)
      assert(partitionPredicate(query).isDefined)
    }
  }

  test("Spark Read: partition pushdown — non-matching partition prunes to empty (PK table)") {
    withPkPartitionedTable {
      val query = sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE dt = '2099-01-01'")
      checkAnswer(query, Nil)
      assert(partitionPredicate(query).isDefined)
    }
  }

  test("Spark Read: partition pushdown — predicate on non-partition column not extracted") {
    withPkPartitionedTable {
      val query =
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE amount = 603 ORDER BY orderId")
      checkAnswer(query, Row(800L, 23L, 603, "addr3", "2026-01-02") :: Nil)
      // amount is not a partition key — no partition predicate extracted.
      assert(partitionPredicate(query).isEmpty)
    }
  }

  test("Spark Read: scan description surfaces partition filter when pushed (PK table)") {
    withPkPartitionedTable {
      val withPart = sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE dt = '2026-01-01'")
      val noPart = sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE amount = 603")
      val withDesc = flussUpsertScan(withPart).get.description()
      val noDesc = flussUpsertScan(noPart).get.description()
      assert(withDesc.contains("[PartitionFilter:"))
      assert(withDesc.contains("dt"))
      assert(!noDesc.contains("PartitionFilter"))
    }
  }

  test("Spark Read: mixed partition and non-partition filter (PK table)") {
    withPkPartitionedTable {
      val query = sql(
        s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE dt = '2026-01-01' AND amount > 601")
      checkAnswer(query, Row(700L, 22L, 602, "addr2", "2026-01-01") :: Nil)
      // Partition predicate extracted for partition pruning
      assert(partitionPredicate(query).isDefined)
      // Non-partition predicate (amount > 601) remains as a Filter node in the plan
      val executedPlan = query.queryExecution.executedPlan match {
        case aqe: AdaptiveSparkPlanExec => aqe.executedPlan
        case e: SparkPlan => e
      }
      assert(
        executedPlan.exists(_.isInstanceOf[FilterExec]),
        s"Expected Filter node in plan for non-partition predicate, got: $executedPlan")

      val numRowsRead = executedPlan
        .collectFirst { case b: BatchScanExec => b.metrics(FlussMetrics.NUM_ROWS_READ).value }
        .getOrElse(0L)
      assert(numRowsRead == 2L, s"Expected 2 rows read for single partition, got $numRowsRead")
    }
  }

  test("Spark Read: partition-only filter should not leave FilterExec in plan (PK table)") {
    withPkPartitionedTable {
      val query = sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE dt = '2026-01-01'")
      checkAnswer(
        query,
        Row(700L, 22L, 602, "addr2", "2026-01-01") :: Row(
          600L,
          21L,
          601,
          "addr1",
          "2026-01-01") :: Nil)
      // Partition predicate extracted for partition pruning
      assert(partitionPredicate(query).isDefined)
      // No FilterExec should remain since all predicates are partition predicates
      val executedPlan = query.queryExecution.executedPlan match {
        case aqe: AdaptiveSparkPlanExec => aqe.executedPlan
        case e: SparkPlan => e
      }
      assert(
        !executedPlan.exists(_.isInstanceOf[FilterExec]),
        s"Expected no Filter node in plan for partition-only predicate, got: $executedPlan")

      val numRowsRead = executedPlan
        .collectFirst { case b: BatchScanExec => b.metrics(FlussMetrics.NUM_ROWS_READ).value }
        .getOrElse(0L)
      assert(numRowsRead == 2L, s"Expected 2 rows read for single partition, got $numRowsRead")
    }
  }

  private def withPkPartitionedTable(body: => Unit): Unit = withTable(testTableName) {
    sql(s"""
           |CREATE TABLE $DEFAULT_DATABASE.$testTableName (
           |  orderId BIGINT, itemId BIGINT, amount INT, address STRING, dt STRING
           |)
           |PARTITIONED BY (dt)
           |TBLPROPERTIES("primary.key" = "orderId,dt", "bucket.num" = 1)""".stripMargin)
    sql(s"""
           |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
           |(600L, 21L, 601, "addr1", "2026-01-01"), (700L, 22L, 602, "addr2", "2026-01-01"),
           |(800L, 23L, 603, "addr3", "2026-01-02"), (900L, 24L, 604, "addr4", "2026-01-02"),
           |(1000L, 25L, 605, "addr5", "2026-01-03")
           |""".stripMargin)
    body
  }

  test("Spark Read: primary key table limit pushdown") {
    withPkPartitionedTable {
      val dfNoLimit = sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName")
      assert(flussUpsertScan(dfNoLimit).flatMap(_.limit).isEmpty)

      val dfLimit =
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE dt = '2026-01-01' LIMIT 1")
      assert(flussUpsertScan(dfLimit).flatMap(_.limit).contains(1))

      // Verify limit pushdown actually reduces rows read via metrics
      dfLimit.collect()
      val batchScanExec = dfLimit.queryExecution.executedPlan.collectFirst {
        case b: BatchScanExec => b
      }.get
      val numRowsRead = batchScanExec.metrics(FlussMetrics.NUM_ROWS_READ).value
      assert(numRowsRead == 1L, s"Expected 1 rows read with limit pushdown, got $numRowsRead")
    }
  }

  test("Spark Read: primary key table batch read has no data hole with monotonic keys") {
    val tableName = scopedTableName("fluss_fault_test_pk")
    withTable(tableName) {
      val tablePath = createTablePath(tableName)
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$tableName (seq_id BIGINT, payload STRING)
             |TBLPROPERTIES("primary.key" = "seq_id", "bucket.num" = 1)
             |""".stripMargin)

      // First batch: seq_id 1..100, materialized into a kv snapshot.
      val firstBatch = (1 to 100).map(i => s"($i, 'v$i')").mkString(", ")
      sql(s"INSERT INTO $DEFAULT_DATABASE.$tableName VALUES $firstBatch")
      flussServer.triggerAndWaitSnapshot(tablePath)

      // Second batch: seq_id 101..200, only present in the log tail. All keys are
      // strictly greater than the max key in the snapshot, mimicking a datagen job
      // that keeps appending monotonically increasing primary keys.
      val secondBatch = (101 to 200).map(i => s"($i, 'v$i')").mkString(", ")
      sql(s"INSERT INTO $DEFAULT_DATABASE.$tableName VALUES $secondBatch")

      // total_count must equal max_seq - min_seq + 1, i.e. no data hole.
      checkAnswer(
        sql(s"""
               |SELECT COUNT(*) AS total_count, MAX(seq_id) AS max_seq, MIN(seq_id) AS min_seq
               |FROM $DEFAULT_DATABASE.$tableName""".stripMargin),
        Row(200L, 200L, 1L) :: Nil
      )
    }
  }

  private def partitionPredicate(df: DataFrame): Option[org.apache.fluss.predicate.Predicate] = {
    flussUpsertScan(df).flatMap(_.partitionPredicate)
  }

  private def flussUpsertScan(df: DataFrame): Option[FlussUpsertScan] = {
    // AQE hides the scan under an adaptive wrapper in executedPlan, so check optimizedPlan too.
    val scans =
      df.queryExecution.executedPlan.collect {
        case b: BatchScanExec => b.scan
      } ++ df.queryExecution.optimizedPlan.collect {
        case relation: DataSourceV2ScanRelation => relation.scan
      }
    scans.collectFirst { case f: FlussUpsertScan => f }
  }
}
