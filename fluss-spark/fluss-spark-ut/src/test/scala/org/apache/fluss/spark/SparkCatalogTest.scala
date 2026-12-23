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

import org.apache.fluss.config.ConfigOptions
import org.apache.fluss.exception.{InvalidAlterTableException, InvalidPartitionException}
import org.apache.fluss.metadata._
import org.apache.fluss.types.{DataTypes, RowType}

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.analysis.PartitionsAlreadyExistException
import org.apache.spark.sql.connector.catalog.Identifier
import org.assertj.core.api.Assertions.{assertThat, assertThatList}
import org.scalatest.matchers.should.Matchers.{a, convertToAnyShouldWrapper}

import java.util.concurrent.ExecutionException

import scala.collection.JavaConverters._

class SparkCatalogTest extends FlussSparkTestBase {

  protected def lakeFormat: Option[DataLakeFormat] = None

  test("Catalog: namespaces") {
    // Always a default database 'fluss'.
    checkAnswer(sql("SHOW DATABASES"), Row(DEFAULT_DATABASE) :: Nil)

    sql("CREATE DATABASE testdb COMMENT 'created by spark'")
    checkAnswer(sql("SHOW DATABASES"), Row(DEFAULT_DATABASE) :: Row("testdb") :: Nil)

    checkAnswer(
      sql("DESC DATABASE testdb").filter("info_name != 'Owner'"),
      Row("Catalog Name", "fluss_catalog") :: Row("Namespace Name", "testdb") :: Row(
        "Comment",
        "created by spark") :: Nil
    )

    sql("DROP DATABASE testdb")
    checkAnswer(sql("SHOW DATABASES"), Row(DEFAULT_DATABASE) :: Nil)
  }

  test("Catalog: basic table") {
    val tableName = scopedTableName("test_tbl")
    val partitionedTableName = scopedTableName("test_pt_tbl")

    sql(s"CREATE TABLE $DEFAULT_DATABASE.$tableName (id int, name string) COMMENT 'my test table'")
    checkAnswer(sql("SHOW TABLES"), Row(DEFAULT_DATABASE, tableName, false) :: Nil)
    checkAnswer(
      sql(s"DESC $tableName"),
      Row("id", "int", null) :: Row("name", "string", null) :: Nil)

    val testTable = admin.getTableInfo(TablePath.of(DEFAULT_DATABASE, tableName)).get()
    assertThat(testTable.getTablePath.getTableName).isEqualTo(tableName)
    assertThat(testTable.getComment.orElse(null)).isEqualTo("my test table")
    assertThat(testTable.getRowType).isEqualTo(
      RowType.builder().field("id", DataTypes.INT()).field("name", DataTypes.STRING()).build())

    sql(s"""
           |CREATE TABLE $DEFAULT_DATABASE.$partitionedTableName (id int, name string, pt string)
           |PARTITIONED BY (pt)
           |TBLPROPERTIES("key" = "value")
           |""".stripMargin)

    val testPartitionedTable =
      admin.getTableInfo(TablePath.of(DEFAULT_DATABASE, partitionedTableName)).get()
    assertThat(testPartitionedTable.getRowType).isEqualTo(
      RowType
        .builder()
        .field("id", DataTypes.INT())
        .field("name", DataTypes.STRING())
        .field("pt", DataTypes.STRING())
        .build())
    assertThat(testPartitionedTable.getPartitionKeys.get(0)).isEqualTo("pt")
    assertThat(testPartitionedTable.getCustomProperties.containsKey("key")).isEqualTo(true)
    assertThat(
      testPartitionedTable.getCustomProperties.getRawValue("key").get().asInstanceOf[String])
      .isEqualTo("value")

    sql(s"DROP TABLE $tableName")
    sql(s"DROP TABLE $partitionedTableName")
    checkAnswer(sql("SHOW TABLES"), Nil)
  }

  test("Catalog: show tables") {
    val tableName = scopedTableName("test_tbl")
    val secondTableName = scopedTableName("test_tbl1")
    val anotherTableName = scopedTableName("tbl_a")

    withTable(tableName, secondTableName, anotherTableName) {
      sql(
        s"CREATE TABLE $DEFAULT_DATABASE.$tableName (id int, name string) COMMENT 'my test table'")
      sql(
        s"CREATE TABLE $DEFAULT_DATABASE.$secondTableName (id int, name string) COMMENT 'my test table1'")
      sql(
        s"CREATE TABLE $DEFAULT_DATABASE.$anotherTableName (id int, name string) COMMENT 'my table a'")

      checkAnswer(
        sql("SHOW TABLES"),
        Row("fluss", tableName, false) :: Row("fluss", secondTableName, false) :: Row(
          "fluss",
          anotherTableName,
          false) :: Nil)

      checkAnswer(
        sql(s"SHOW TABLES in $DEFAULT_DATABASE"),
        Row("fluss", tableName, false) :: Row("fluss", secondTableName, false) :: Row(
          "fluss",
          anotherTableName,
          false) :: Nil)

      checkAnswer(
        sql(s"SHOW TABLES from $DEFAULT_DATABASE"),
        Row("fluss", tableName, false) :: Row("fluss", secondTableName, false) :: Row(
          "fluss",
          anotherTableName,
          false) :: Nil
      )

      checkAnswer(
        sql(s"SHOW TABLES from $DEFAULT_DATABASE like 'test_*'"),
        Row("fluss", tableName, false) :: Row("fluss", secondTableName, false) :: Nil)
    }
  }

  test("Catalog: primary-key table") {
    val tableName = scopedTableName("test_tbl")
    val secondTableName = scopedTableName("test_tbl2")

    sql(s"""
           |CREATE TABLE $DEFAULT_DATABASE.$tableName (id int, name string, pt string)
           |PARTITIONED BY (pt)
           |TBLPROPERTIES("primary.key" = "id,pt")
           |""".stripMargin)

    val tbl1 = admin.getTableInfo(TablePath.of(DEFAULT_DATABASE, tableName)).get()
    assertThatList(tbl1.getPrimaryKeys).hasSameElementsAs(Seq("id", "pt").toList.asJava)
    assertThat(tbl1.getNumBuckets).isEqualTo(1)
    assertThat(tbl1.getBucketKeys.contains("id")).isEqualTo(true)
    assertThat(tbl1.getPartitionKeys.contains("pt")).isEqualTo(true)

    sql(
      s"""
         |CREATE TABLE $DEFAULT_DATABASE.$secondTableName (pk1 int, pk2 long, name string, pt1 string, pt2 string)
         |PARTITIONED BY (pt1, pt2)
         |TBLPROPERTIES("primary.key" = "pk1,pk2,pt1,pt2", "bucket.num" = 3, "bucket.key" = "pk1")
         |""".stripMargin)

    val tbl2 = admin.getTableInfo(TablePath.of(DEFAULT_DATABASE, secondTableName)).get()
    assertThatList(tbl2.getPrimaryKeys).hasSameElementsAs(
      Seq("pk1", "pk2", "pt1", "pt2").toList.asJava)
    assertThat(tbl2.getNumBuckets).isEqualTo(3)
    assertThatList(tbl2.getBucketKeys).hasSameElementsAs(Seq("pk1").toList.asJava)
  }

  test("Catalog: check namespace and table created by admin") {
    val dbName = "db_by_fluss_admin"
    val tblName = scopedTableName("tbl_by_fluss_admin")
    val catalog = spark.sessionState.catalogManager.currentCatalog.asInstanceOf[SparkCatalog]

    // check namespace
    val dbDesc = DatabaseDescriptor.builder().comment("created by admin").build()
    admin.createDatabase(dbName, dbDesc, true).get()
    assert(catalog.namespaceExists(Array(dbName)))
    checkAnswer(sql("SHOW DATABASES"), Row(DEFAULT_DATABASE) :: Row(dbName) :: Nil)

    // check table
    val tablePath = TablePath.of(dbName, tblName)
    val rt = RowType
      .builder()
      .field("id", DataTypes.INT())
      .field("name", DataTypes.STRING())
      .field("pt", DataTypes.STRING())
      .build()
    val tableDesc = TableDescriptor
      .builder()
      .schema(Schema.newBuilder().fromRowType(rt).build())
      .partitionedBy("pt")
      .build()
    admin.createTable(tablePath, tableDesc, false).get()
    assert(
      catalog.tableExists(Identifier.of(Array(tablePath.getDatabaseName), tablePath.getTableName)))
    val expectDescTable = Seq(
      Row("id", "int", null),
      Row("name", "string", null),
      Row("pt", "string", null),
      Row("# Partition Information", "", ""),
      Row("# col_name", "data_type", "comment"),
      Row("pt", "string", null)
    )
    checkAnswer(
      sql(s"DESC $dbName.$tblName"),
      expectDescTable
    )

    admin.dropTable(tablePath, true).get()
    checkAnswer(sql(s"SHOW TABLES IN $dbName"), Nil)

    admin.dropDatabase(dbName, true, true).get()
    checkAnswer(sql("SHOW DATABASES"), Row(DEFAULT_DATABASE) :: Nil)
  }

  protected def modifyTablePropertiesWithCheck(): Unit = {
    val tableName = scopedTableName("t")

    withTable(tableName) {
      sql(
        s"CREATE TABLE $DEFAULT_DATABASE.$tableName (id int, name string) TBLPROPERTIES('key1' = 'value1', '${SparkConnectorOptions.BUCKET_NUMBER.key()}' = 3)")
      var flussTable = admin.getTableInfo(createTablePath(tableName)).get()
      assertResult(flussTable.getNumBuckets, "check bucket num")(3)
      val expectTableProperties = if (lakeFormat.isDefined) {
        Map(
          ConfigOptions.TABLE_REPLICATION_FACTOR.key() -> "1",
          ConfigOptions.TABLE_DATALAKE_FORMAT.key() -> lakeFormat.get.toString)
      } else {
        Map(ConfigOptions.TABLE_REPLICATION_FACTOR.key() -> "1")
      }
      assertResult(expectTableProperties, "check table properties")(
        flussTable.getProperties.toMap.asScala)
      assert(
        flussTable.getCustomProperties.toMap.asScala.getOrElse("key1", "non-exists") == "value1")

      sql(s"ALTER TABLE $tableName SET TBLPROPERTIES('key1' = 'value2', 'key2' = 'value2')")
      flussTable = admin.getTableInfo(createTablePath(tableName)).get()
      assertResult(expectTableProperties, "check table properties")(
        flussTable.getProperties.toMap.asScala)
      assert(
        flussTable.getCustomProperties.toMap.asScala.getOrElse("key1", "non-exists") == "value2")
      assert(
        flussTable.getCustomProperties.toMap.asScala.getOrElse("key2", "non-exists") == "value2")

      sql(s"ALTER TABLE $tableName UNSET TBLPROPERTIES('key1', 'key2')")
      flussTable = admin.getTableInfo(createTablePath(tableName)).get()
      assert(!flussTable.getCustomProperties.toMap.asScala.contains("key1"))
      assert(!flussTable.getCustomProperties.toMap.asScala.contains("key2"))

      // no error if unset not-exists key
      sql(s"ALTER TABLE $tableName UNSET TBLPROPERTIES('key1')")

      // Most table properties with prefix of 'table.' are not allowed to be modified.
      intercept[ExecutionException] {
        sql(
          s"ALTER TABLE $tableName SET TBLPROPERTIES('${ConfigOptions.TABLE_REPLICATION_FACTOR.key()}' = '2')")
      }.getCause.shouldBe(a[InvalidAlterTableException])
    }
  }

  test("Catalog: set/remove table properties") {
    modifyTablePropertiesWithCheck()
  }

  test("Partition: NULL cannot create or drop the default value of a NOT NULL key") {
    val table = scopedTableName("null_partitions")
    withTable(table) {
      sql(s"CREATE TABLE $table (id INT, pt INT NOT NULL) PARTITIONED BY (pt)")
      intercept[InvalidPartitionException] {
        sql(s"ALTER TABLE $table ADD PARTITION (pt = NULL)")
      }
      assert(admin.listPartitionInfos(createTablePath(table)).get().isEmpty)
      sql(s"ALTER TABLE $table ADD PARTITION (pt = 0)")
      intercept[InvalidPartitionException] {
        sql(s"ALTER TABLE $table DROP IF EXISTS PARTITION (pt = NULL)")
      }
      checkAnswer(sql(s"SHOW PARTITIONS $table"), Seq(Row("pt=0")))
    }
  }

  test("Partition: ADD IF NOT EXISTS and DROP respect existing physical encodings") {
    Seq(
      ("BOOLEAN", "TRUE", "true"),
      ("INT", "01", "1"),
      ("DOUBLE", "Infinity", "'Infinity'"),
      ("FLOAT", "123456790", "'123456790'"),
      ("DOUBLE", "1_0E23", "'1e23'"),
      ("DOUBLE", "5_684341886080802E-14", "'5.684341886080802E-14'")
    )
      .foreach {
        case (dataType, raw, literal) =>
          val table = scopedTableName("legacy_" + dataType.toLowerCase(java.util.Locale.ROOT))
          val path = createTablePath(table)
          withTable(table) {
            sql(s"CREATE TABLE $table (id INT, pt $dataType) PARTITIONED BY (pt)")
            admin.createPartition(path, new PartitionSpec(Map("pt" -> raw).asJava), false).get()
            sql(s"ALTER TABLE $table ADD IF NOT EXISTS PARTITION (pt = $literal)")
            assert(
              admin.listPartitionInfos(path).get().asScala.map(_.getPartitionName).toList == List(
                raw))
            sql(s"ALTER TABLE $table DROP PARTITION (pt = $literal)")
            assert(admin.listPartitionInfos(path).get().isEmpty)
          }
      }
  }

  test("Partition: signed zero aliases must both reach the DROP ambiguity check") {
    val table = scopedTableName("signed_zero")
    val path = createTablePath(table)
    withTable(table) {
      sql(s"CREATE TABLE $table (id INT, pt DOUBLE) PARTITIONED BY (pt)")
      Seq("0_0", "-0_0").foreach {
        raw => admin.createPartition(path, new PartitionSpec(Map("pt" -> raw).asJava), false).get()
      }
      intercept[InvalidPartitionException](sql(s"ALTER TABLE $table DROP PARTITION (pt = 0)"))
      assert(admin.listPartitionInfos(path).get().size() == 2)
    }
  }

  test("Partition: predicate scans read tables containing legacy Spark date names") {
    val table = scopedTableName("legacy_dates")
    val path = createTablePath(table)
    withTable(table) {
      sql(s"CREATE TABLE $table (id INT, dt DATE) PARTITIONED BY (dt)")
      admin.createPartition(path, new PartitionSpec(Map("dt" -> "20454").asJava), false).get()
      sql(s"INSERT INTO $table VALUES (1, DATE '2026-01-02'), (2, DATE '2026-01-03')")
      checkAnswer(sql(s"SELECT id FROM $table WHERE dt = DATE '2026-01-02'"), Seq(Row(1)))
      sql(s"ALTER TABLE $table DROP PARTITION (dt = DATE '2026-01-01')")
      assert(admin.listPartitionInfos(path).get().size() == 2)
    }
  }

  test("Partition: DATE DDL and writes use the same partition with reordered keys") {
    val table = scopedTableName("date_partitions")
    val path = createTablePath(table)
    withTable(table) {
      sql(s"CREATE TABLE $table (id INT, dt DATE, region STRING) PARTITIONED BY (region, dt)")
      val spec = "dt = DATE '2026-01-01', region = 'east'"
      sql(s"ALTER TABLE $table ADD PARTITION ($spec)")
      sql(s"ALTER TABLE $table ADD IF NOT EXISTS PARTITION ($spec)")
      sql(
        s"INSERT INTO $table VALUES (1, DATE '2026-01-01', 'east'), (2, DATE '2026-01-02', 'west')")
      checkAnswer(
        sql(s"SHOW PARTITIONS $table PARTITION (dt = DATE '2026-01-01')"),
        Seq(Row("dt=2026-01-01/region=east")))
      assert(
        admin.listPartitionInfos(path).get().asScala.map(_.getPartitionName).toSet ==
          Set("east$2026-01-01", "west$2026-01-02"))
      sql(s"ALTER TABLE $table DROP PARTITION ($spec)")
      sql(s"ALTER TABLE $table DROP IF EXISTS PARTITION ($spec)")
      checkAnswer(sql(s"SHOW PARTITIONS $table"), Seq(Row("dt=2026-01-02/region=west")))
    }
  }

  test("Partition: timestamp DDL preserves microseconds and session time zone semantics") {
    val table = scopedTableName("timestamp_partitions")
    withSQLConf("spark.sql.session.timeZone" -> "Asia/Shanghai") {
      withTable(table) {
        sql(
          s"CREATE TABLE $table (id INT, ntz TIMESTAMP_NTZ, ltz TIMESTAMP_LTZ) PARTITIONED BY (ntz, ltz)")
        val spec = "ntz = '1969-12-31 23:59:59.999999', ltz = '1970-01-01 08:00:00.123456'"
        sql(s"ALTER TABLE $table ADD PARTITION ($spec)")
        val partitions = admin.listPartitionInfos(createTablePath(table)).get().asScala
        assert(
          partitions.map(_.getPartitionName).toList ==
            List("1969-12-31-23-59-59_999999$1970-01-01-00-00-00_123456"))
        assert(sql(s"SHOW PARTITIONS $table PARTITION ($spec)").collect().length == 1)
        sql(s"ALTER TABLE $table DROP PARTITION ($spec)")
        assert(admin.listPartitionInfos(createTablePath(table)).get().isEmpty)
      }
    }
  }

  test("Partition: targeted DDL detects only nanosecond partitions in the same microsecond") {
    val table = scopedTableName("nanosecond_partitions")
    val path = createTablePath(table)
    withTable(table) {
      val schema = Schema
        .newBuilder()
        .column("id", DataTypes.INT())
        .column("region", DataTypes.STRING())
        .column("ts", DataTypes.TIMESTAMP(9))
        .build()
      createFlussTable(
        path,
        TableDescriptor
          .builder()
          .schema(schema)
          .partitionedBy("region", "ts")
          .distributedBy(1)
          .build())
      val other =
        new PartitionSpec(Map("region" -> "east", "ts" -> "1970-01-01-00-00-00_123457789").asJava)
      admin.createPartition(path, other, false).get()
      val spec = "region = 'east', ts = '1970-01-01 00:00:00.123456'"
      sql(s"ALTER TABLE $table ADD PARTITION ($spec)")
      assert(sql(s"SHOW PARTITIONS $table PARTITION ($spec)").collect().length == 1)
      sql(s"ALTER TABLE $table DROP PARTITION ($spec)")
      assert(
        admin.listPartitionInfos(path).get().asScala.map(_.getPartitionSpec).toList == List(other))

      // Spark resolves this literal to .123457 before calling the connector.
      val nanos = "region = 'east', ts = '1970-01-01 00:00:00.123457789'"
      sql(s"ALTER TABLE $table ADD IF NOT EXISTS PARTITION ($nanos)")
      assert(admin.listPartitionInfos(path).get().size() == 1)
      val exact =
        new PartitionSpec(Map("region" -> "east", "ts" -> "1970-01-01-00-00-00_123457").asJava)
      admin.createPartition(path, exact, false).get()
      intercept[InvalidPartitionException](sql(s"ALTER TABLE $table DROP PARTITION ($nanos)"))
      assert(
        admin.listPartitionInfos(path).get().asScala.map(_.getPartitionSpec).toSet == Set(
          other,
          exact))
    }
  }

  test("Partition: show partitions") {
    val tableName = scopedTableName("t")

    withTable(tableName) {
      sql(
        s"CREATE TABLE $tableName (id int, name string, pt1 string, pt2 int) PARTITIONED BY (pt1, pt2)")
      sql(s"INSERT INTO $tableName values(1, 'a', 'a', 1), (2, 'b', 'a', 2), (3, 'c', 'c', 3)")

      var expect = Seq(Row("pt1=a/pt2=1"), Row("pt1=a/pt2=2"), Row("pt1=c/pt2=3"))
      checkAnswer(sql(s"SHOW PARTITIONS $tableName"), expect)
      expect = Seq(Row("pt1=a/pt2=1"), Row("pt1=a/pt2=2"))
      checkAnswer(sql(s"SHOW PARTITIONS $tableName PARTITION (pt1 = 'a')"), expect)
    }
  }

  test("Partition: add partition") {
    val tableName = scopedTableName("t")

    withTable(tableName) {
      sql(
        s"CREATE TABLE $tableName (id int, name string, pt1 string, pt2 int) PARTITIONED BY (pt1, pt2)")

      // add from sparksql
      sql(s"ALTER TABLE $tableName ADD PARTITION (pt1 = 'b', pt2 = 1)")
      var expect = Seq(Row("pt1=b/pt2=1"))
      checkAnswer(sql(s"SHOW PARTITIONS $tableName"), expect)
      sql(s"ALTER TABLE $tableName ADD IF NOT EXISTS PARTITION (pt1 = 'b', pt2 = 1)")
      checkAnswer(sql(s"SHOW PARTITIONS $tableName"), expect)

      // add from fluss
      val map = Map("pt1" -> "b", "pt2" -> "2")
      admin.createPartition(createTablePath(tableName), new PartitionSpec(map.asJava), false).get()
      expect = Seq(Row("pt1=b/pt2=1"), Row("pt1=b/pt2=2"))
      checkAnswer(sql(s"SHOW PARTITIONS $tableName"), expect)

      intercept[AnalysisException](
        sql(s"ALTER TABLE $tableName ADD PARTITION (pt1 = 'b', pt2 = 1)"))
      intercept[AnalysisException](
        sql(s"ALTER TABLE $tableName ADD PARTITION (pt1 = 'b', pt3 = 1)"))
      intercept[PartitionsAlreadyExistException](
        sql(s"ALTER TABLE $tableName ADD PARTITION (pt1 = 'b', pt2 = 1)"))
    }
  }

  test("Partition: drop partition") {
    val tableName = scopedTableName("t")

    withTable(tableName) {
      sql(
        s"CREATE TABLE $tableName (id int, name string, pt1 string, pt2 int) PARTITIONED BY (pt1, pt2)")
      sql(s"INSERT INTO $tableName values(1, 'a', 'a', 1), (2, 'b', 'a', 2), (3, 'c', 'c', 3)")

      // drop from sparksql
      sql(s"ALTER TABLE $tableName DROP PARTITION (pt1 = 'a', pt2 = 2)")
      var expect = Seq(Row("pt1=a/pt2=1"), Row("pt1=c/pt2=3"))
      checkAnswer(sql(s"SHOW PARTITIONS $tableName"), expect)
      sql(s"ALTER TABLE $tableName DROP IF EXISTS PARTITION (pt1 = 'a', pt2 = 2)")
      checkAnswer(sql(s"SHOW PARTITIONS $tableName"), expect)

      // drop from fluss
      val map = Map("pt1" -> "c", "pt2" -> "3")
      admin.dropPartition(createTablePath(tableName), new PartitionSpec(map.asJava), false).get()
      expect = Seq(Row("pt1=a/pt2=1"))
      checkAnswer(sql(s"SHOW PARTITIONS $tableName"), expect)

      // spark does not support drop partial partition
      intercept[AnalysisException](sql(s"ALTER TABLE $tableName DROP PARTITION (pt1 = 'a')"))
    }
  }
}
