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

import org.apache.fluss.exception.InvalidPartitionException
import org.apache.fluss.metadata.{PartitionSpec, Schema, TableChange, TableDescriptor, TablePath}
import org.apache.fluss.row.{GenericRow, TimestampLtz, TimestampNtz}
import org.apache.fluss.spark.read.{FlussAppendScan, FlussMetrics, FlussScan}
import org.apache.fluss.types.{DataType, DataTypeChecks, DataTypes}

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.InputPartition
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2ScanRelation}
import org.assertj.core.api.Assertions.assertThat

import java.util.Collections

import scala.collection.JavaConverters._

class SparkLogTableReadTest extends FlussSparkTestBase {

  private def testTableName: String = scopedTableName("t")

  test("Spark Read: log table") {
    withTable(testTableName) {
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (orderId BIGINT, itemId BIGINT, amount INT, address STRING)
             |""".stripMargin)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName
             |VALUES
             |(600L, 21L, 601, "addr1"), (700L, 22L, 602, "addr2"),
             |(800L, 23L, 603, "addr3"), (900L, 24L, 604, "addr4"),
             |(1000L, 25L, 605, "addr5")
             |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName ORDER BY orderId"),
        Row(600L, 21L, 601, "addr1") ::
          Row(700L, 22L, 602, "addr2") ::
          Row(800L, 23L, 603, "addr3") ::
          Row(900L, 24L, 604, "addr4") ::
          Row(1000L, 25L, 605, "addr5") :: Nil
      )

      // projection
      checkAnswer(
        sql(s"SELECT address, itemId FROM $DEFAULT_DATABASE.$testTableName ORDER BY orderId"),
        Row("addr1", 21L) ::
          Row("addr2", 22L) ::
          Row("addr3", 23L) ::
          Row("addr4", 24L) ::
          Row("addr5", 25L) :: Nil
      )

      // filter
      checkAnswer(
        sql(
          s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE amount % 2 = 0 ORDER BY orderId"),
        Row(700L, 22L, 602, "addr2") ::
          Row(900L, 24L, 604, "addr4") :: Nil
      )

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(700L, 220L, 602, "addr2"),
             |(900L, 240L, 604, "addr4"),
             |(1100L, 260L, 606, "addr6")
             |""".stripMargin)
      // projection + filter
      checkAnswer(
        sql(s"""
               |SELECT orderId, itemId FROM $DEFAULT_DATABASE.$testTableName
               |WHERE orderId >= 900 ORDER BY orderId, itemId""".stripMargin),
        Row(900L, 24L) ::
          Row(900L, 240L) ::
          Row(1000L, 25L) ::
          Row(1100L, 260L) :: Nil
      )

      // Insert one row with a NULL nullable column to make the COUNT(nullable_col)
      // assertion below actually discriminate between row count and non-null count.
      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(1200L, 270L, 607, NULL)
             |""".stripMargin)

      // COUNT(*) / COUNT(1) — empty projection case
      checkAnswer(sql(s"SELECT COUNT(*) FROM $DEFAULT_DATABASE.$testTableName"), Row(9L) :: Nil)
      checkAnswer(sql(s"SELECT COUNT(1) FROM $DEFAULT_DATABASE.$testTableName"), Row(9L) :: Nil)

      // COUNT(*) with filter — verifies the non-empty-projection path is unaffected
      checkAnswer(
        sql(s"SELECT COUNT(*) FROM $DEFAULT_DATABASE.$testTableName WHERE orderId >= 900"),
        Row(5L) :: Nil
      )

      // COUNT on a nullable column — address is nullable STRING and one row has NULL,
      // so COUNT(address) must be strictly less than COUNT(*).
      checkAnswer(
        sql(s"SELECT COUNT(address) FROM $DEFAULT_DATABASE.$testTableName"),
        Row(8L) :: Nil
      )
    }
  }

  test("Spark Read: both signs of zero match on a table with legacy date partitions") {
    val table = scopedTableName("signed_zero")
    withTable(table) {
      sql(s"CREATE TABLE $table (id INT, dt DATE, v DOUBLE) PARTITIONED BY (dt, v)")
      val legacy = new PartitionSpec(Map("dt" -> "20454", "v" -> "1_0").asJava)
      admin.createPartition(createTablePath(table), legacy, false).get()
      sql(s"""INSERT INTO $table VALUES
             |(1, DATE '2026-01-02', CAST('-0.0' AS DOUBLE)),
             |(2, DATE '2026-01-03', CAST('0.0' AS DOUBLE))""".stripMargin)
      val query = sql(s"SELECT id FROM $table WHERE v = 0D")
      checkAnswer(query, Seq(Row(1), Row(2)))
      assert(partitionPredicate(query).isDefined)
      checkAnswer(sql(s"SELECT id FROM $table WHERE v < 0D"), Nil)
      checkAnswer(sql(s"SELECT id FROM $table WHERE v IN (0D, 2D)"), Seq(Row(1), Row(2)))
    }
  }

  test("Spark Read: timestamp partition pruning uses the value visible to Spark") {
    Seq(
      (9, TimestampNtz.fromMillis(123L, 456789), "123456"),
      (3, TimestampNtz.fromMicros(123456L), "123")
    ).foreach {
      case (precision, timestamp, fraction) =>
        withTimestampPartition(DataTypes.TIMESTAMP(precision), timestamp) {
          table =>
            val literal = s"TIMESTAMP_NTZ '1970-01-01 00:00:00.$fraction'"
            val query = sql(s"SELECT id FROM $table WHERE pt = $literal")
            checkAnswer(query, Seq(Row(1)))
            assert(partitionPredicate(query).isDefined)
            checkAnswer(sql(s"SELECT id FROM $table WHERE pt > $literal"), Nil)
            if (precision == 3) {
              val original = "'1970-01-01 00:00:00.123456'"
              checkAnswer(sql(s"SELECT id FROM $table WHERE pt = TIMESTAMP_NTZ $original"), Nil)
              intercept[InvalidPartitionException](
                sql(s"ALTER TABLE $table DROP PARTITION (pt=$original)"))
            }
        }
    }
  }

  test("Spark DDL: a legacy millisecond partition shares its identifier with a new write") {
    withTimestampPartition(DataTypes.TIMESTAMP(3), TimestampNtz.fromMicros(123456L)) {
      table =>
        val path = createTablePath(table)
        val literal = "'1970-01-01 00:00:00.123'"
        val spec = s"PARTITION (pt=$literal)"
        sql(s"ALTER TABLE $table ADD IF NOT EXISTS $spec")
        assert(admin.listPartitionInfos(path).get().size() == 1)
        assert(sql(s"SHOW PARTITIONS $table $spec").collect().length == 1)
        sql(s"INSERT INTO $table VALUES (2, TIMESTAMP_NTZ $literal)")
        intercept[InvalidPartitionException](sql(s"SHOW PARTITIONS $table"))
        intercept[InvalidPartitionException](sql(s"ALTER TABLE $table DROP $spec"))
        assert(admin.listPartitionInfos(path).get().size() == 2)
        checkAnswer(
          sql(s"SELECT id FROM $table WHERE pt = TIMESTAMP_NTZ $literal"),
          Seq(Row(1), Row(2)))
    }
  }

  test("Spark Read: old year-zero rows cannot be filtered by their year-one partition name") {
    withTimestampPartition(DataTypes.TIMESTAMP(6), TimestampNtz.fromMicros(-62167219200000000L)) {
      table =>
        checkAnswer(
          sql(s"SELECT id FROM $table WHERE pt = TIMESTAMP_NTZ '0000-01-01 00:00:00'"),
          Seq(Row(1)))
        checkAnswer(
          sql(s"SELECT id FROM $table WHERE pt = TIMESTAMP_NTZ '0001-01-01 00:00:00'"),
          Nil)
    }
  }

  test("Spark Read: an LTZ year-of-era alias must not select or delete an earlier instant") {
    withSQLConf("spark.sql.session.timeZone" -> "UTC") {
      withTimestampPartition(
        DataTypes.TIMESTAMP_LTZ(6),
        TimestampLtz.fromEpochMicros(-62167219200000001L)) {
        table =>
          val alias = "'0002-12-31 23:59:59.999999'"
          checkAnswer(sql(s"SELECT id FROM $table WHERE pt = TIMESTAMP $alias"), Nil)
          checkAnswer(
            sql(s"SELECT id FROM $table WHERE pt < TIMESTAMP '0002-01-01 00:00:00'"),
            Seq(Row(1)))
          intercept[InvalidPartitionException](
            sql(s"ALTER TABLE $table DROP PARTITION (pt=$alias)"))
          checkAnswer(sql(s"SELECT id FROM $table"), Seq(Row(1)))
      }
    }
  }

  // Use the native writer to reproduce existing registrations independently of Spark's checks.
  private def withTimestampPartition(
      tpe: DataType,
      timestamp: AnyRef)(body: String => Unit): Unit = {
    val table = scopedTableName(s"timestamp_read_${DataTypeChecks.getPrecision(tpe)}")
    val path = createTablePath(table)
    withTable(table) {
      val schema = Schema
        .newBuilder()
        .column("id", DataTypes.INT())
        .column("pt", tpe)
        .build()
      createFlussTable(
        path,
        TableDescriptor.builder().schema(schema).partitionedBy("pt").distributedBy(1).build())
      val source = loadFlussTable(path)
      try {
        val writer = source.newAppend().createWriter()
        val result = writer.append(GenericRow.of(Int.box(1), timestamp))
        writer.flush()
        result.get()
      } finally {
        source.close()
      }
      body(table)
    }
  }

  test("Spark Read: partitioned log table") {
    withTable(testTableName) {
      sql(
        s"""
           |CREATE TABLE $DEFAULT_DATABASE.$testTableName (orderId BIGINT, itemId BIGINT, amount INT, address STRING, dt STRING)
           |PARTITIONED BY (dt)
           |""".stripMargin
      )

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(600L, 21L, 601, "addr1", "2026-01-01"), (700L, 22L, 602, "addr2", "2026-01-01"),
             |(800L, 23L, 603, "addr3", "2026-01-02"), (900L, 24L, 604, "addr4", "2026-01-02"),
             |(1000L, 25L, 605, "addr5", "2026-01-03")
             |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName ORDER BY orderId"),
        Row(600L, 21L, 601, "addr1", "2026-01-01") ::
          Row(700L, 22L, 602, "addr2", "2026-01-01") ::
          Row(800L, 23L, 603, "addr3", "2026-01-02") ::
          Row(900L, 24L, 604, "addr4", "2026-01-02") ::
          Row(1000L, 25L, 605, "addr5", "2026-01-03") :: Nil
      )

      // Read with partition filter
      checkAnswer(
        sql(
          s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE dt = '2026-01-01' ORDER BY orderId"),
        Row(600L, 21L, 601, "addr1", "2026-01-01") ::
          Row(700L, 22L, 602, "addr2", "2026-01-01") :: Nil
      )

      // Read with multiple partitions filter
      checkAnswer(
        sql(s"""
               |SELECT orderId, address, dt FROM $DEFAULT_DATABASE.$testTableName
               |WHERE dt IN ('2026-01-01', '2026-01-02')
               |ORDER BY orderId""".stripMargin),
        Row(600L, "addr1", "2026-01-01") ::
          Row(700L, "addr2", "2026-01-01") ::
          Row(800L, "addr3", "2026-01-02") ::
          Row(900L, "addr4", "2026-01-02") :: Nil
      )

      // COUNT(*) on partitioned log table
      checkAnswer(sql(s"SELECT COUNT(*) FROM $DEFAULT_DATABASE.$testTableName"), Row(5L) :: Nil)

      // COUNT(*) with partition filter
      checkAnswer(
        sql(s"SELECT COUNT(*) FROM $DEFAULT_DATABASE.$testTableName WHERE dt = '2026-01-01'"),
        Row(2L) :: Nil
      )
    }
  }

  test("Spark: all data types") {
    withTable(testTableName) {
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (
             |id INT,
             |flag BOOLEAN,
             |small SHORT,
             |value INT,
             |big BIGINT,
             |real FLOAT,
             |amount DOUBLE,
             |name STRING,
             |decimal_val DECIMAL(10, 2),
             |date_val DATE,
             |timestamp_ntz_val TIMESTAMP,
             |timestamp_ltz_val TIMESTAMP_LTZ
             |)""".stripMargin)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(1, true, 100s, 1000, 10000L, 12.34f, 56.78, "string_val",
             | 123.45, DATE "2026-01-01", TIMESTAMP "2026-01-01 12:00:00", TIMESTAMP "2026-01-01 12:00:00"),
             |(2, false, 200s, 2000, 20000L, 23.45f, 67.89, "another_str",
             | 223.45, DATE "2026-01-02", TIMESTAMP "2026-01-02 12:00:00", TIMESTAMP "2026-01-02 12:00:00")
             |""".stripMargin)

      // Read all data types
      checkAnswer(
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName"),
        Row(
          1,
          true,
          100.toShort,
          1000,
          10000L,
          12.34f,
          56.78,
          "string_val",
          java.math.BigDecimal.valueOf(123.45),
          java.sql.Date.valueOf("2026-01-01"),
          java.sql.Timestamp.valueOf("2026-01-01 12:00:00"),
          java.sql.Timestamp.valueOf("2026-01-01 12:00:00")
        ) :: Row(
          2,
          false,
          200.toShort,
          2000,
          20000L,
          23.45f,
          67.89,
          "another_str",
          java.math.BigDecimal.valueOf(223.45),
          java.sql.Date.valueOf("2026-01-02"),
          java.sql.Timestamp.valueOf("2026-01-02 12:00:00"),
          java.sql.Timestamp.valueOf("2026-01-02 12:00:00")
        ) :: Nil
      )

      // Test projection on selected columns
      checkAnswer(
        sql(s"SELECT id, name, amount FROM $DEFAULT_DATABASE.$testTableName ORDER BY id"),
        Row(1, "string_val", java.math.BigDecimal.valueOf(56.78)) ::
          Row(2, "another_str", java.math.BigDecimal.valueOf(67.89)) :: Nil
      )

      // Filter by boolean field
      checkAnswer(
        sql(
          s"SELECT id, flag, name FROM $DEFAULT_DATABASE.$testTableName WHERE flag = true ORDER BY id"),
        Row(1, true, "string_val") :: Nil
      )

      // Filter by numeric field
      checkAnswer(
        sql(
          s"SELECT id, value, name FROM $DEFAULT_DATABASE.$testTableName WHERE value > 1500 ORDER BY id"),
        Row(2, 2000, "another_str") :: Nil
      )

      // Filter by string field
      checkAnswer(
        sql(
          s"SELECT id, name FROM $DEFAULT_DATABASE.$testTableName WHERE name LIKE '%another%' ORDER BY id"),
        Row(2, "another_str") :: Nil
      )
    }
  }

  test("Spark Read: log table projection with type-dependent columns") {
    withTable(testTableName) {
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (
             |id INT,
             |ts TIMESTAMP,
             |name STRING,
             |arr ARRAY<INT>,
             |struct_col STRUCT<col1: INT, col2: STRING>,
             |ts_ltz TIMESTAMP_LTZ
             |)""".stripMargin)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(1, TIMESTAMP "2026-01-01 12:00:00", "a", ARRAY(1, 2), STRUCT(10, 'x'),
             | TIMESTAMP "2026-01-01 12:00:00"),
             |(2, TIMESTAMP "2026-01-02 12:00:00", "b", ARRAY(3, 4), STRUCT(20, 'y'),
             | TIMESTAMP "2026-01-02 12:00:00")
             |""".stripMargin)

      // Projection reorders type-dependent columns (array, timestamp, struct)
      checkAnswer(
        sql(s"SELECT arr, ts, struct_col FROM $DEFAULT_DATABASE.$testTableName ORDER BY ts"),
        Row(Seq(1, 2), java.sql.Timestamp.valueOf("2026-01-01 12:00:00"), Row(10, "x")) ::
          Row(Seq(3, 4), java.sql.Timestamp.valueOf("2026-01-02 12:00:00"), Row(20, "y")) :: Nil
      )

      // Projection with timestamp_ltz at shifted ordinal
      checkAnswer(
        sql(s"SELECT ts_ltz, name FROM $DEFAULT_DATABASE.$testTableName ORDER BY name"),
        Row(java.sql.Timestamp.valueOf("2026-01-01 12:00:00"), "a") ::
          Row(java.sql.Timestamp.valueOf("2026-01-02 12:00:00"), "b") :: Nil
      )
    }
  }

  test("Spark Read: nested data types table") {
    withTable(testTableName) {
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (
             |id INT,
             |arr ARRAY<INT>,
             |map MAP<STRING, INT>,
             |struct_col STRUCT<col1: INT, col2: STRING>
             |)""".stripMargin)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(1, ARRAY(1, 2, 3), MAP("k1", 111, "k2", 222), STRUCT(100, 'nested_value')),
             |(2, ARRAY(7, 8, 9), MAP("k1", 333, "k2", 444), STRUCT(200, 'nested_value2'))
             |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName ORDER BY id"),
        Row(
          1,
          Seq(1, 2, 3),
          Map("k1" -> 111, "k2" -> 222),
          Row(100, "nested_value")
        ) :: Row(
          2,
          Seq(7, 8, 9),
          Map("k1" -> 333, "k2" -> 444),
          Row(200, "nested_value2")
        ) :: Nil
      )
    }
  }

  test("Spark Read: filter pushdown — equality on integer column") {
    withSampleTable {
      val query =
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE amount = 603 ORDER BY orderId")
      checkAnswer(query, Row(800L, 23L, 603, "addr3") :: Nil)
      assertPushedNames(query, Set("="))
    }
  }

  test("Spark Read: filter pushdown — range predicate on bigint column") {
    withSampleTable {
      val query =
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE orderId >= 900 ORDER BY orderId")
      checkAnswer(
        query,
        Row(900L, 24L, 604, "addr4") ::
          Row(1000L, 25L, 605, "addr5") :: Nil)
      assertPushedNames(query, Set(">="))
    }
  }

  test("Spark Read: filter pushdown — AND of two pushable predicates") {
    withSampleTable {
      val query = sql(s"""
                         |SELECT * FROM $DEFAULT_DATABASE.$testTableName
                         |WHERE orderId >= 700 AND amount < 605
                         |ORDER BY orderId""".stripMargin)
      checkAnswer(
        query,
        Row(700L, 22L, 602, "addr2") ::
          Row(800L, 23L, 603, "addr3") ::
          Row(900L, 24L, 604, "addr4") :: Nil)
      val pushed = pushedPredicates(query).map(_.name())
      assert(pushed.contains(">=") && pushed.contains("<"))
    }
  }

  test("Spark Read: filter pushdown — IS NULL / IS NOT NULL on string column") {
    withSampleTable {
      val query =
        sql(s"SELECT COUNT(*) FROM $DEFAULT_DATABASE.$testTableName WHERE address IS NOT NULL")
      checkAnswer(query, Row(5L) :: Nil)
      assertPushedNames(query, Set("IS_NOT_NULL"))
    }
  }

  test("Spark Read: filter pushdown — LIKE 'prefix%' is pushed as STARTS_WITH") {
    withSampleTable {
      val query =
        sql(
          s"SELECT orderId FROM $DEFAULT_DATABASE.$testTableName WHERE address LIKE 'addr%' ORDER BY orderId")
      checkAnswer(query, Row(600L) :: Row(700L) :: Row(800L) :: Row(900L) :: Row(1000L) :: Nil)
      assertPushedNames(query, Set("STARTS_WITH"))
    }
  }

  test("Spark Read: filter pushdown — IN on string column") {
    withSampleTable {
      val query = sql(s"""
                         |SELECT orderId FROM $DEFAULT_DATABASE.$testTableName
                         |WHERE address IN ('addr1', 'addr3')
                         |ORDER BY orderId""".stripMargin)
      checkAnswer(query, Row(600L) :: Row(800L) :: Nil)
      val pushed = pushedPredicates(query).map(_.name())
      // Spark may rewrite small INs as =/OR.
      assertThat(pushed.exists(name => name == "IN" || name == "=" || name == "OR")).isTrue
    }
  }

  test("Spark Read: filter pushdown — non-pushable predicate falls back to Spark") {
    withSampleTable {
      val query =
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE amount % 2 = 0 ORDER BY orderId")
      checkAnswer(
        query,
        Row(700L, 22L, 602, "addr2") ::
          Row(900L, 24L, 604, "addr4") :: Nil)
      val pushed = pushedPredicates(query).map(_.name())
      assertThat(pushed.exists(_ == "=")).isFalse
    }
  }

  test("Spark Read: filter pushdown — mixed pushable + non-pushable") {
    withSampleTable {
      val query = sql(s"""
                         |SELECT * FROM $DEFAULT_DATABASE.$testTableName
                         |WHERE orderId >= 700 AND amount % 2 = 0
                         |ORDER BY orderId""".stripMargin)
      checkAnswer(
        query,
        Row(700L, 22L, 602, "addr2") ::
          Row(900L, 24L, 604, "addr4") :: Nil)
      val pushed = pushedPredicates(query).map(_.name())
      assert(pushed.contains(">="))
    }
  }

  test("Spark Read: filter pushdown is skipped for non-ARROW log format") {
    val tableName = scopedTableName("indexed")
    withTable(tableName) {
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$tableName (
             |  orderId BIGINT,
             |  amount  INT
             |) TBLPROPERTIES('table.log.format' = 'indexed')""".stripMargin)
      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$tableName VALUES
             |(600L, 601), (700L, 602), (800L, 603)""".stripMargin)

      val query =
        sql(s"SELECT * FROM $DEFAULT_DATABASE.$tableName WHERE amount = 602 ORDER BY orderId")
      checkAnswer(query, Row(700L, 602) :: Nil)
      assert(pushedPredicates(query).isEmpty)
    }
  }

  test("Spark Read: filter pushdown — DATE and TIMESTAMP_NTZ literals") {
    val tableName = scopedTableName("typed")
    withTable(tableName) {
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$tableName (
             |  id INT,
             |  dt DATE,
             |  ts TIMESTAMP_NTZ
             |)""".stripMargin)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$tableName VALUES
             |(1, DATE '2026-01-01', TIMESTAMP_NTZ '2026-01-01 12:00:00'),
             |(2, DATE '2026-01-02', TIMESTAMP_NTZ '2026-01-02 12:00:00'),
             |(3, DATE '2026-01-03', TIMESTAMP_NTZ '2026-01-03 12:00:00')
             |""".stripMargin)

      val byDate =
        sql(s"SELECT id FROM $DEFAULT_DATABASE.$tableName WHERE dt = DATE '2026-01-02'")
      checkAnswer(byDate, Row(2) :: Nil)
      assertPushedNames(byDate, Set("="))

      val byTs = sql(s"""SELECT id FROM $DEFAULT_DATABASE.$tableName
                        |WHERE ts >= TIMESTAMP_NTZ '2026-01-02 00:00:00'""".stripMargin)
      checkAnswer(byTs, Row(2) :: Row(3) :: Nil)
      assertPushedNames(byTs, Set(">="))
    }
  }

  test("Spark Read: filter pushdown on partitioned log table — data column") {
    withTable(testTableName) {
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (
             |  orderId BIGINT, itemId BIGINT, amount INT, address STRING, dt STRING
             |)
             |PARTITIONED BY (dt)""".stripMargin)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(600L, 21L, 601, "addr1", "2026-01-01"), (700L, 22L, 602, "addr2", "2026-01-01"),
             |(800L, 23L, 603, "addr3", "2026-01-02"), (900L, 24L, 604, "addr4", "2026-01-02"),
             |(1000L, 25L, 605, "addr5", "2026-01-03")
             |""".stripMargin)

      val query =
        sql(s"SELECT orderId, amount, dt FROM $DEFAULT_DATABASE.$testTableName WHERE amount = 603")
      checkAnswer(query, Row(800L, 603, "2026-01-02") :: Nil)
      assertPushedNames(query, Set("="))
      // amount is not a partition key — no partition predicate extracted.
      assert(partitionPredicate(query).isEmpty)
    }
  }

  test("Spark Read: partition pushdown — equality on partition key") {
    withPartitionedTable {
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

  test("Spark Read: partition pushdown — IN on partition key") {
    withPartitionedTable {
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

  test("Spark Read: partition pushdown — mixed partition and data column") {
    withPartitionedTable {
      // dt portion goes to partition pruning; amount portion is residual / data-side pushdown.
      val query = sql(s"""
                         |SELECT orderId FROM $DEFAULT_DATABASE.$testTableName
                         |WHERE dt = '2026-01-02' AND amount > 603 ORDER BY orderId""".stripMargin)
      checkAnswer(query, Row(900L) :: Nil)
      assert(partitionPredicate(query).isDefined)
      assert(pushedPredicates(query).nonEmpty)
    }
  }

  test("Spark Read: partition pushdown — non-matching partition prunes to empty") {
    withPartitionedTable {
      val query = sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE dt = '2099-01-01'")
      checkAnswer(query, Nil)
      assert(partitionPredicate(query).isDefined)
    }
  }

  test("Spark Read: partition pushdown skips bucket count checks for pruned partitions") {
    withTable(testTableName) {
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (id INT, pt INT)
             |PARTITIONED BY (pt)
             |TBLPROPERTIES ('bucket.num' = '1')""".stripMargin)
      sql(s"INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES (10, 1)")
      admin
        .alterTable(
          TablePath.of(DEFAULT_DATABASE, testTableName),
          Collections.singletonList(TableChange.modifyBucketCount(2)),
          false)
        .get()
      sql(s"INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES (20, 2)")

      checkAnswer(
        sql(s"SELECT id FROM $DEFAULT_DATABASE.$testTableName WHERE pt >= 2"),
        Row(20) :: Nil)
      val selected = sql(s"SELECT id FROM $DEFAULT_DATABASE.$testTableName WHERE pt < 2")
      val scan = selected.queryExecution.optimizedPlan
        .collect { case relation: DataSourceV2ScanRelation => relation.scan }
        .collectFirst { case scan: FlussAppendScan => scan }
        .get
      val error = intercept[UnsupportedOperationException] {
        scan.toBatch.planInputPartitions()
      }
      assert(error.getMessage.contains("has bucket count 1 but the table-level count is 2"))
    }
  }

  test("Spark Read: IN and second precision prune old bucket counts before validation") {
    val first = "TIMESTAMP_NTZ '2026-01-01 00:00:00'"
    val next = "TIMESTAMP_NTZ '2026-01-02 00:00:00'"
    val last = "TIMESTAMP_NTZ '2026-01-03 00:00:00'"
    Seq(
      (DataTypes.DOUBLE(), "9D", "1D", "pt IN (0D, 1D)"),
      (DataTypes.TIMESTAMP(3), first, next, s"pt IN ($next, $last)"),
      (DataTypes.TIMESTAMP(0), first, next, s"pt = $next")
    ).zipWithIndex.foreach {
      case ((tpe, oldValue, newValue, filter), i) =>
        val table = scopedTableName(s"bucket_pruning_$i")
        val path = createTablePath(table)
        withTable(table) {
          val schema = Schema.newBuilder().column("id", DataTypes.INT()).column("pt", tpe).build()
          createFlussTable(
            path,
            TableDescriptor.builder().schema(schema).partitionedBy("pt").distributedBy(1).build())
          sql(s"INSERT INTO $table VALUES (1, $oldValue)")
          admin
            .alterTable(path, Collections.singletonList(TableChange.modifyBucketCount(2)), false)
            .get()
          sql(s"INSERT INTO $table VALUES (2, $newValue)")
          checkAnswer(sql(s"SELECT id FROM $table WHERE $filter"), Seq(Row(2)))
        }
    }
  }

  test("Spark Read: partition pushdown — all supported types") {
    withTable(testTableName) {
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (
             |  id INT,
             |  p_bool BOOLEAN, p_int_eq INT, p_int_range INT,
             |  p_bigint BIGINT, p_float FLOAT, p_double DOUBLE,
             |  p_string STRING, p_binary BINARY,
             |  p_date DATE, p_ts TIMESTAMP, p_ts_ntz TIMESTAMP_NTZ)
             |PARTITIONED BY (
             |  p_bool, p_int_eq, p_int_range, p_bigint, p_float, p_double,
             |  p_string, p_binary, p_date, p_ts, p_ts_ntz)""".stripMargin)
      sql(s"""INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(1, false, 10, 10, 99999L, CAST(12.5 AS FLOAT), 7.88, 'hello',
             |  CAST('Hi' AS BINARY), DATE '2026-01-01',
             |  TIMESTAMP '2026-01-01 12:00:00', TIMESTAMP_NTZ '2026-01-01 12:00:00'),
             |(2, true, 11, 2, 99998L, CAST(13.5 AS FLOAT), 8.88, 'world',
             |  CAST('Bye' AS BINARY), DATE '2026-01-02',
             |  TIMESTAMP '2026-01-02 12:00:00', TIMESTAMP_NTZ '2026-01-02 12:00:00')
             |""".stripMargin)

      val query = sql(s"""
                         |SELECT id FROM $DEFAULT_DATABASE.$testTableName WHERE
                         |  p_bool = false AND p_int_eq = 10 AND p_int_range > 2
                         |  AND p_bigint = 99999L
                         |  AND p_float = CAST(12.5 AS FLOAT) AND p_double = 7.88
                         |  AND p_string = 'hello' AND p_binary = CAST('Hi' AS BINARY)
                         |  AND p_date = DATE '2026-01-01'
                         |  AND p_ts = TIMESTAMP '2026-01-01 12:00:00'
                         |  AND p_ts_ntz = TIMESTAMP_NTZ '2026-01-01 12:00:00'
                         |""".stripMargin)
      checkAnswer(query, Row(1) :: Nil)
      assert(partitionPredicate(query).isDefined)
    }
  }

  test("Spark Read: scan description surfaces partition filter when pushed") {
    withPartitionedTable {
      val withPart = sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE dt = '2026-01-01'")
      val noPart = sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName WHERE amount = 603")
      val withDesc = flussAppendScans(withPart).head.description()
      val noDesc = flussAppendScans(noPart).head.description()
      assert(withDesc.contains("[PartitionFilter:"))
      assert(withDesc.contains("dt"))
      assert(!noDesc.contains("PartitionFilter"))
    }
  }

  private def withPartitionedTable(body: => Unit): Unit = withTable(testTableName) {
    sql(s"""
           |CREATE TABLE $DEFAULT_DATABASE.$testTableName (
           |  orderId BIGINT, itemId BIGINT, amount INT, address STRING, dt STRING
           |)
           |PARTITIONED BY (dt)""".stripMargin)
    sql(s"""
           |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
           |(600L, 21L, 601, "addr1", "2026-01-01"), (700L, 22L, 602, "addr2", "2026-01-01"),
           |(800L, 23L, 603, "addr3", "2026-01-02"), (900L, 24L, 604, "addr4", "2026-01-02"),
           |(1000L, 25L, 605, "addr5", "2026-01-03")
           |""".stripMargin)
    body
  }

  private def withSampleTable(body: => Unit): Unit = withTable(testTableName) {
    sql(s"""
           |CREATE TABLE $DEFAULT_DATABASE.$testTableName (
           |  orderId BIGINT,
           |  itemId  BIGINT,
           |  amount  INT,
           |  address STRING
           |)""".stripMargin)
    sql(s"""
           |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
           |(600L, 21L, 601, 'addr1'), (700L, 22L, 602, 'addr2'),
           |(800L, 23L, 603, 'addr3'), (900L, 24L, 604, 'addr4'),
           |(1000L, 25L, 605, 'addr5')
           |""".stripMargin)
    body
  }

  private def pushedPredicates(df: DataFrame): Array[Predicate] = {
    flussAppendScans(df).flatMap(_.pushedSparkPredicates).toArray
  }

  private def partitionPredicate(df: DataFrame): Option[org.apache.fluss.predicate.Predicate] = {
    flussAppendScans(df).flatMap(_.partitionPredicate).headOption
  }

  private def flussAppendScans(df: DataFrame): Seq[FlussAppendScan] = {
    // AQE hides the scan under an adaptive wrapper in executedPlan, so check optimizedPlan too.
    val scans =
      df.queryExecution.executedPlan.collect {
        case b: BatchScanExec => b.scan
      } ++ df.queryExecution.optimizedPlan.collect {
        case relation: DataSourceV2ScanRelation => relation.scan
      }
    scans.collect { case f: FlussAppendScan => f }
  }

  private def assertPushedNames(df: DataFrame, expected: Set[String]): Unit = {
    val pushed = pushedPredicates(df).map(_.name()).toSet
    assert(
      expected.exists(pushed.contains),
      s"Expected any of $expected in pushed predicates, got $pushed")
  }

  test("Spark Read: log table scan metrics") {
    withTable(testTableName) {
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (id INT, name STRING)
             |""".stripMargin)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')
             |""".stripMargin)

      val df = sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName")

      // Verify scan description and supportedCustomMetrics before execution
      val scan = df.queryExecution.optimizedPlan
        .collectFirst { case r: DataSourceV2ScanRelation => r }
        .get
        .scan
        .asInstanceOf[FlussScan]

      assert(scan.description().contains("FlussScan"))
      assert(scan.description().contains("Append"))
      assert(scan.supportedCustomMetrics().exists(_.name() == FlussMetrics.NUM_ROWS_READ))

      // Execute the query to trigger metric accumulation
      df.collect()

      // Verify numRowsRead is accumulated in BatchScanExec after execution
      val batchScanExec = df.queryExecution.executedPlan.collectFirst {
        case b: BatchScanExec => b
      }.get

      val numRowsRead = batchScanExec.metrics(FlussMetrics.NUM_ROWS_READ).value
      assert(numRowsRead == 5L, s"Expected 5 rows read, got $numRowsRead")
    }
  }

  test("Spark Read: limit pushdown") {
    withTable(testTableName) {
      sql(s"""
             |CREATE TABLE $DEFAULT_DATABASE.$testTableName (id INT, name STRING)
             |""".stripMargin)

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$testTableName VALUES
             |(1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')
             |""".stripMargin)

      val dfNoLimit = sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName")
      assert(flussAppendScans(dfNoLimit).flatMap(_.limit).isEmpty)

      val dfLimit = sql(s"SELECT * FROM $DEFAULT_DATABASE.$testTableName LIMIT 2")
      assert(flussAppendScans(dfLimit).flatMap(_.limit).distinct == Seq(2))

      // Verify limit pushdown actually reduces rows read via metrics
      dfLimit.collect()
      val batchScanExec = dfLimit.queryExecution.executedPlan.collectFirst {
        case b: BatchScanExec => b
      }.get
      val numRowsRead = batchScanExec.metrics(FlussMetrics.NUM_ROWS_READ).value
      assert(numRowsRead == 2L, s"Expected 2 rows read with limit pushdown, got $numRowsRead")
    }
  }

  test("Spark Read: split partition by config") {
    val tableName = scopedTableName("t_partition")
    withSampleTable {
      withSQLConf(
        s"${SparkFlussConf.SPARK_FLUSS_CONF_PREFIX}${SparkFlussConf.SCAN_MAX_RECORDS_PER_PARTITION.key()}"
          -> "2") {
        val df = sql(s"SELECT amount FROM $DEFAULT_DATABASE.$testTableName ORDER BY orderId")
        checkAnswer(df, Row(601) :: Row(602) :: Row(603) :: Row(604) :: Row(605) :: Nil)

        val partitions = getInputPartitions(df)
        assertThat(partitions.length).isEqualTo(3)
      }
    }

    withTable(tableName) {
      sql(
        s"""
           |CREATE TABLE $DEFAULT_DATABASE.$tableName (orderId BIGINT, itemId BIGINT, amount INT, address STRING, dt STRING)
           |PARTITIONED BY (dt)
           |""".stripMargin
      )

      sql(s"""
             |INSERT INTO $DEFAULT_DATABASE.$tableName VALUES
             |(600L, 21L, 601, "addr1", "2026-01-01"), (700L, 22L, 602, "addr2", "2026-01-01"),
             |(800L, 23L, 603, "addr3", "2026-01-02"), (900L, 24L, 604, "addr4", "2026-01-02"),
             |(1000L, 25L, 605, "addr5", "2026-01-03")
             |""".stripMargin)
      Seq((0, 3), (1, 5), (2, 3)).foreach {
        case (maxRecords, expectedPartitions) =>
          withClue(s"maxRecords = $maxRecords, expectedPartitions = $expectedPartitions") {
            withSQLConf(
              s"${SparkFlussConf.SPARK_FLUSS_CONF_PREFIX}${SparkFlussConf.SCAN_MAX_RECORDS_PER_PARTITION.key()}"
                -> maxRecords.toString) {
              val df = sql(s"SELECT * FROM $DEFAULT_DATABASE.$tableName ORDER BY orderId")
              checkAnswer(
                df,
                Row(600L, 21L, 601, "addr1", "2026-01-01") ::
                  Row(700L, 22L, 602, "addr2", "2026-01-01") ::
                  Row(800L, 23L, 603, "addr3", "2026-01-02") ::
                  Row(900L, 24L, 604, "addr4", "2026-01-02") ::
                  Row(1000L, 25L, 605, "addr5", "2026-01-03") :: Nil
              )

              val partitions = getInputPartitions(df)
              assertThat(partitions.length).isEqualTo(expectedPartitions)
            }
          }
      }
    }
  }

  private def getInputPartitions(df: DataFrame): Seq[InputPartition] = {
    df.queryExecution.executedPlan match {
      case aeq: AdaptiveSparkPlanExec =>
        aeq.inputPlan.collect { case b: BatchScanExec => b.inputPartitions }.flatten
      case e =>
        e.collect {
          case b: BatchScanExec => b.inputPartitions
          case _ => Seq.empty[InputPartition]
        }.flatten
    }
  }
}
