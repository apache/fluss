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

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.connector.read.LocalScan
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation

class SparkAggregatePushDownTest extends FlussSparkTestBase {

  private def t: String = s"$DEFAULT_DATABASE.${scopedTableName("t")}"

  private def scanRelation(df: DataFrame): DataSourceV2ScanRelation =
    df.queryExecution.optimizedPlan.collectFirst { case r: DataSourceV2ScanRelation => r }.get

  private def assertCount(df: DataFrame, expected: Long, pushedDown: Boolean): Unit = {
    val scan = scanRelation(df).scan
    assert(scan.isInstanceOf[LocalScan] == pushedDown, s"unexpected scan: ${scan.description()}")
    checkAnswer(df, Row(expected) :: Nil)
  }

  private def assertCount(query: String, expected: Long, pushedDown: Boolean): Unit =
    assertCount(sql(query), expected, pushedDown)

  test("Spark Read: COUNT(*) pushdown on log table") {
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, name STRING)")
      assertCount(s"SELECT COUNT(*) FROM $t", 0, pushedDown = true)

      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, NULL), (3, 'c')")
      assertCount(s"SELECT COUNT(*) FROM $t", 3, pushedDown = true)
      assertCount(s"SELECT COUNT(1) FROM $t", 3, pushedDown = true)

      // Anything that is not a plain table row count still scans.
      assertCount(s"SELECT COUNT(name) FROM $t", 2, pushedDown = false)
      assertCount(s"SELECT COUNT(*) FROM $t WHERE id > 1", 2, pushedDown = false)
      val grouped = sql(s"SELECT COUNT(*) FROM $t GROUP BY id")
      assert(!scanRelation(grouped).scan.isInstanceOf[LocalScan])
      checkAnswer(grouped, Row(1L) :: Row(1L) :: Row(1L) :: Nil)

      // A time-range read covers only part of the table.
      val incremental = spark.read
        .option(SparkFlussConf.SCAN_INCREMENTAL_START_TIMESTAMP.key(), "0")
        .table(t)
        .groupBy()
        .count()
      assertCount(incremental, 3, pushedDown = false)
    }
  }

  test("Spark Read: COUNT(*) pushdown on partitioned log table") {
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, dt STRING) PARTITIONED BY (dt)")
      sql(s"INSERT INTO $t VALUES (1, '2026-01-01'), (2, '2026-01-01'), (3, '2026-01-02')")
      assertCount(s"SELECT COUNT(*) FROM $t", 3, pushedDown = true)
      // The row count covers the whole table, so a partition filter must not use it.
      assertCount(s"SELECT COUNT(*) FROM $t WHERE dt = '2026-01-01'", 2, pushedDown = false)
    }
  }

  test("Spark Read: COUNT(*) pushdown on primary key table") {
    withTable(t) {
      sql(s"""CREATE TABLE $t (id INT, name STRING)
             |TBLPROPERTIES("primary.key" = "id", "bucket.num" = 2)""".stripMargin)
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      sql(s"INSERT INTO $t VALUES (3, 'c2')")
      assertCount(s"SELECT COUNT(*) FROM $t", 3, pushedDown = true)
    }
  }

  test("Spark Read: COUNT(*) falls back to a scan when no exact row count exists") {
    Seq("\"table.changelog.image\" = \"wal\"", "\"table.kv.ttl\" = \"1 h\"").foreach {
      property =>
        withTable(t) {
          sql(s"""CREATE TABLE $t (id INT, name STRING)
                 |TBLPROPERTIES("primary.key" = "id", "bucket.num" = 2, $property)""".stripMargin)
          sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")
          assertCount(s"SELECT COUNT(*) FROM $t", 2, pushedDown = false)
        }
    }
  }
}
