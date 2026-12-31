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

import org.apache.fluss.client.admin.Admin
import org.apache.fluss.config.Configuration
import org.apache.fluss.exception.{InvalidPartitionException, UnknownServerException}
import org.apache.fluss.metadata.{PartitionInfo, PartitionSpec, ResolvedPartitionSpec, Schema, TableDescriptor, TableInfo, TablePath}
import org.apache.fluss.predicate.{Predicate, PredicateBuilder}
import org.apache.fluss.spark.utils.SparkPartitionPredicate
import org.apache.fluss.types.{DataType, DataTypes}

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.unsafe.types.UTF8String
import org.mockito.ArgumentMatchers.{any, anyBoolean, eq => eqTo}
import org.mockito.Mockito.{mock, never, times, verify, verifyNoInteractions, when}
import org.scalatest.funsuite.AnyFunSuite

import java.time.{DateTimeException, LocalDateTime, ZoneOffset}
import java.util.concurrent.{CompletableFuture, ExecutionException}
import java.util.concurrent.TimeUnit.SECONDS

import scala.collection.JavaConverters._

class SparkPartitionManagementTest extends AnyFunSuite {
  private val path = TablePath.of("db", "t")

  private def tableWithPartitions(dataType: DataType, values: String*): (SparkTable, Admin) = {
    val descriptor = TableDescriptor
      .builder()
      .schema(Schema.newBuilder().column("pt", dataType).build())
      .partitionedBy("pt")
      .distributedBy(1)
      .build()
    val info = TableInfo.of(path, 1L, 1, descriptor, "remote", 0L, 0L)
    val admin = mock(classOf[Admin])
    val partitions = values.zipWithIndex.map {
      case (value, i) =>
        new PartitionInfo(i, ResolvedPartitionSpec.fromPartitionValue("pt", value), null, 1)
    }
    when(admin.listPartitionInfos(path))
      .thenReturn(CompletableFuture.completedFuture(partitions.asJava))
    // Return a superset so matching also exercises client-side verification of the raw spec.
    when(admin.listPartitionInfos(eqTo(path), any(classOf[PartitionSpec])))
      .thenReturn(CompletableFuture.completedFuture(partitions.asJava))
    when(admin.listPartitionInfosByPredicate(eqTo(info), any(classOf[Predicate]), eqTo(false)))
      .thenReturn(CompletableFuture.completedFuture(partitions.asJava))
    (new SparkTable(path, info, new Configuration(), admin), admin)
  }

  test("reject null identifiers before reading primitive fields, including NOT NULL keys") {
    Seq(DataTypes.INT(), DataTypes.BOOLEAN(), DataTypes.DATE(), DataTypes.TIMESTAMP(6)).foreach {
      t =>
        val (table, admin) = tableWithPartitions(t.copy(false), "0")
        val id = InternalRow(null)
        intercept[InvalidPartitionException](table.partitionExists(id))
        intercept[InvalidPartitionException](table.listPartitionIdentifiers(Array("pt"), id))
        intercept[InvalidPartitionException](
          table.createPartition(id, java.util.Collections.emptyMap()))
        intercept[InvalidPartitionException](table.dropPartition(id))
        verifyNoInteractions(admin)
    }
  }

  test("validate temporal ranges before looking up or creating a partition") {
    Seq(
      (DataTypes.DATE(), InternalRow(-719529)),
      (DataTypes.DATE(), InternalRow(2932897)),
      (DataTypes.TIME(3), InternalRow(-1)),
      (DataTypes.TIME(3), InternalRow(86400000)),
      (DataTypes.TIMESTAMP(6), InternalRow(253402300800000000L)),
      (DataTypes.TIMESTAMP_LTZ(6), InternalRow(-62167273140000001L))
    ).foreach {
      case (dataType, id) =>
        val (table, admin) = tableWithPartitions(dataType)
        intercept[InvalidPartitionException](table.partitionExists(id))
        intercept[InvalidPartitionException](
          table.createPartition(id, java.util.Collections.emptyMap()))
        intercept[InvalidPartitionException](table.dropPartition(id))
        verifyNoInteractions(admin)
    }
  }

  test("legacy and cross-client partition identifiers retain their physical names on drop") {
    Seq(
      (DataTypes.BOOLEAN(), "TRUE", InternalRow(true)),
      (DataTypes.INT(), "01", InternalRow(1)),
      (DataTypes.FLOAT(), "-Infinity", InternalRow(Float.NegativeInfinity)),
      (DataTypes.DOUBLE(), "Infinity", InternalRow(Double.PositiveInfinity)),
      (DataTypes.FLOAT(), "123456790", InternalRow(123456790f)),
      (DataTypes.FLOAT(), "2097152_3", InternalRow(2097152.25f)),
      (DataTypes.FLOAT(), "9_671407E24", InternalRow(Math.scalb(1.0f, 83))),
      (DataTypes.DOUBLE(), "5_684341886080802E-14", InternalRow(Math.scalb(1.0d, -44))),
      (DataTypes.DOUBLE(), "0_00000000000005684341886080802", InternalRow(Math.scalb(1.0d, -44))),
      (DataTypes.DOUBLE(), "1_0E23", InternalRow(1e23)),
      (DataTypes.DOUBLE(), "9_999999999999999E22", InternalRow(1e23)),
      (DataTypes.DATE(), "20454", InternalRow(20454)),
      (DataTypes.TIMESTAMP(6), "-1", InternalRow(-1L)),
      (DataTypes.TIMESTAMP(6), "0000-01-01-00-00-00_", InternalRow(-62167219200000000L)),
      (DataTypes.TIMESTAMP_LTZ(6), "123456", InternalRow(123456L)),
      (DataTypes.TIMESTAMP_LTZ(6), "-62167273140000000", InternalRow(-62167273140000000L)),
      (DataTypes.TIMESTAMP_LTZ(6), "253402354739999999", InternalRow(253402354739999999L)),
      (DataTypes.TIME(3), "1000", InternalRow(1000))
    ).foreach {
      case (dataType, value, ident) =>
        val (table, admin) = tableWithPartitions(dataType, value)
        val spec = ResolvedPartitionSpec.fromPartitionValue("pt", value).toPartitionSpec
        when(admin.dropPartition(path, spec, false))
          .thenReturn(CompletableFuture.completedFuture[Void](null))
        assert(table.listPartitionIdentifiers(Array.empty, InternalRow.empty).toList == List(ident))
        assert(table.partitionExists(ident))
        assert(table.dropPartition(ident))
        verify(admin).dropPartition(path, spec, false)
    }
  }

  test("recognize partition encodings from Fluss writers") {
    Seq(
      (DataTypes.BYTES(), "0aff", InternalRow(Array[Byte](10, -1))),
      (DataTypes.FLOAT(), "3_14", InternalRow(3.14f)),
      (DataTypes.DOUBLE(), "1", InternalRow(1.0d)),
      (DataTypes.TIMESTAMP(6), "1970-01-01-00-00-00_120", InternalRow(120000L)),
      (DataTypes.TIMESTAMP(6), "1970-01-01-00-00-00_123456000", InternalRow(123456L)),
      (DataTypes.DOUBLE(), "1_25", InternalRow(1.25d)),
      (DataTypes.TINYINT(), "-1", InternalRow((-1).toByte))
    ).foreach {
      case (dataType, value, ident) =>
        val (table, _) = tableWithPartitions(dataType, value)
        assert(table.listPartitionIdentifiers(Array("pt"), ident).toList == List(ident))
    }
  }

  test("malformed names must not match or drop a different partition") {
    Seq(
      (DataTypes.DOUBLE(), "-NaN", InternalRow(Double.NaN)),
      (DataTypes.DOUBLE(), "1E999", InternalRow(Double.PositiveInfinity)),
      (DataTypes.DOUBLE(), "1E-999", InternalRow(0.0d)),
      (DataTypes.FLOAT(), "1_000000001", InternalRow(1.0f)),
      (DataTypes.INT(), "2147483648", InternalRow(Int.MinValue)),
      (DataTypes.DATE(), "2026-01-01-extra", InternalRow(20454)),
      (DataTypes.TIME(3), "00-60-00_000", InternalRow(3600000)),
      (DataTypes.BYTES(), "zz", InternalRow(Array(0xef.toByte))),
      (DataTypes.TIMESTAMP(9), "1970-01-01-00-00-00_1000000000", InternalRow(1000000L))
    ).foreach {
      case (dataType, value, ident) =>
        val (table, admin) = tableWithPartitions(dataType, value)
        assert(!table.partitionExists(ident))
        assert(!table.dropPartition(ident))
        assert(table.listPartitionIdentifiers(Array("pt"), ident).isEmpty)
        verify(admin, never()).dropPartition(any(), any(), anyBoolean())
        intercept[InvalidPartitionException] {
          table.listPartitionIdentifiers(Array.empty, InternalRow.empty)
        }
    }
  }

  test("exact lookups ignore unrelated invalid partitions in either order") {
    val ident = InternalRow(20454)
    val values = Seq("bad_date", "2026-01-01")
    Seq(values, values.reverse).foreach {
      names =>
        val (table, admin) = tableWithPartitions(DataTypes.DATE(), names: _*)
        assert(table.partitionExists(ident))
        assert(table.listPartitionIdentifiers(Array("pt"), ident).toList == List(ident))
        verify(admin, never()).listPartitionInfos(path)
    }
  }

  test("exact string lookup and drop use the registered spec without listing all partitions") {
    val (table, admin) = tableWithPartitions(DataTypes.STRING(), "east", "west")
    val ident = InternalRow(UTF8String.fromString("east"))
    val spec = ResolvedPartitionSpec.fromPartitionValue("pt", "east").toPartitionSpec
    when(admin.dropPartition(path, spec, false))
      .thenReturn(CompletableFuture.completedFuture[Void](null))
    assert(table.partitionExists(ident))
    assert(table.dropPartition(ident))
    verify(admin, times(2)).listPartitionInfos(path, spec)
    verify(admin, never()).listPartitionInfos(path)
    verify(admin).dropPartition(path, spec, false)
  }

  test("whole-second lookups query only the writer and legacy Spark encodings") {
    val (table, admin) = tableWithPartitions(DataTypes.TIMESTAMP(6))
    assert(!table.partitionExists(InternalRow(0L)))
    verify(admin, times(2)).listPartitionInfos(eqTo(path), any(classOf[PartitionSpec]))
    verify(admin, never()).listPartitionInfos(path)
  }

  test("multi-key lookups push all temporal keys in one predicate") {
    val schema = Schema
      .newBuilder()
      .column("ts", DataTypes.TIMESTAMP(6))
      .column("dt", DataTypes.DATE())
      .build()
    val descriptor =
      TableDescriptor.builder().schema(schema).partitionedBy("dt", "ts").distributedBy(1).build()
    val info = TableInfo.of(path, 1L, 1, descriptor, "remote", 0L, 0L)
    val admin = mock(classOf[Admin])
    val table = new SparkTable(path, info, new Configuration(), admin)
    when(admin.listPartitionInfosByPredicate(eqTo(info), any(classOf[Predicate]), eqTo(false)))
      .thenReturn(
        CompletableFuture.completedFuture(java.util.Collections.emptyList[PartitionInfo]()))
    assert(!table.partitionExists(InternalRow(123456L, 20454)))
    verify(admin).listPartitionInfosByPredicate(eqTo(info), any(classOf[Predicate]), eqTo(false))
    verify(admin, never()).listPartitionInfos(path)
    verify(admin, never()).listPartitionInfos(eqTo(path), any(classOf[PartitionSpec]))
  }

  test("fall back to raw names only for partition parse failures") {
    val (table, admin) = tableWithPartitions(DataTypes.INT(), "bad", "01")
    def failPredicate(error: Throwable): CompletableFuture[java.util.List[PartitionInfo]] = {
      val result = new CompletableFuture[java.util.List[PartitionInfo]]()
      result.completeExceptionally(error)
      result
    }
    when(
      admin
        .listPartitionInfosByPredicate(eqTo(table.tableInfo), any(classOf[Predicate]), eqTo(false)))
      .thenReturn(
        failPredicate(new NumberFormatException("bad")),
        failPredicate(new UnknownServerException("Failed to parse partition 'bad'")),
        failPredicate(new UnknownServerException("unavailable"))
      )
    val id = InternalRow(1)
    assert(table.partitionExists(id))
    assert(table.partitionExists(id))
    val error = intercept[ExecutionException](table.dropPartition(id))
    assert(error.getCause.getMessage == "unavailable")
    verify(admin, times(2)).listPartitionInfos(path)
    verify(admin, never()).dropPartition(any(), any(), anyBoolean())
  }

  test("scans preserve partition parse failures without retrying non-temporal keys") {
    val (table, admin) = tableWithPartitions(DataTypes.INT(), "bad")
    val failure = new UnknownServerException("Failed to parse partition 'bad'")
    val result = new CompletableFuture[java.util.List[PartitionInfo]]()
    result.completeExceptionally(failure)
    val predicate = new PredicateBuilder(table.tableInfo.getRowType).equal(0, Int.box(1))
    when(admin.listPartitionInfosByPredicate(table.tableInfo, predicate, false)).thenReturn(result)
    val error = intercept[ExecutionException] {
      SparkPartitionPredicate.listMatching(admin, table.tableInfo, predicate)
    }
    assert(error.getCause eq failure)
    verify(admin, never()).listPartitionInfos(path)
  }

  test("legacy fallback reports the partition that still cannot be parsed") {
    val (table, admin) = tableWithPartitions(DataTypes.DATE(), "20454", "2026-02-30")
    val predicate = new PredicateBuilder(table.tableInfo.getRowType).equal(0, Int.box(20454))
    val result = new CompletableFuture[java.util.List[PartitionInfo]]()
    result.completeExceptionally(new UnknownServerException("Failed to parse partition '20454'"))
    when(admin.listPartitionInfosByPredicate(table.tableInfo, predicate, false)).thenReturn(result)
    val error = intercept[InvalidPartitionException] {
      SparkPartitionPredicate.listMatching(admin, table.tableInfo, predicate)
    }
    assert(error.getMessage.contains("2026-02-30") && error.getMessage.contains(path.toString))
    assert(error.getCause.isInstanceOf[DateTimeException])
  }

  test("year zero must not resolve to a year one timestamp partition") {
    val (table, admin) = tableWithPartitions(DataTypes.TIMESTAMP(6), "0001-01-01-00-00-00_")
    val yearZero = InternalRow(-62167219200000000L)
    assert(!table.partitionExists(yearZero))
    assert(!table.dropPartition(yearZero))
    intercept[InvalidPartitionException](table.dropPartition(InternalRow(-62135596800000000L)))
    intercept[InvalidPartitionException] {
      table.createPartition(yearZero, java.util.Collections.emptyMap())
    }
    verify(admin, never()).dropPartition(any(), any(), anyBoolean())
    verify(admin, never()).createPartition(any(), any(), anyBoolean())
  }

  test("a sub-microsecond partition cannot be dropped through a truncated identifier") {
    Seq(DataTypes.TIMESTAMP(9), DataTypes.TIMESTAMP_LTZ(9)).foreach {
      dataType =>
        val (table, admin) = tableWithPartitions(dataType, "1969-12-31-23-59-59_999999999")
        assert(table.partitionExists(InternalRow(-1L)))
        intercept[InvalidPartitionException](table.dropPartition(InternalRow(-1L)))
        verify(admin, never()).dropPartition(any(), any(), anyBoolean())
    }
  }

  test("only the end of year two overlaps the earliest legal LTZ instants") {
    val start = SECONDS.toMicros(LocalDateTime.of(2, 12, 31, 9, 1).toEpochSecond(ZoneOffset.UTC))
    val first = "0002-12-31-09-01-00_"
    val previous = "0002-12-31-09-00-59_999999"
    val (table, admin) = tableWithPartitions(DataTypes.TIMESTAMP_LTZ(6), first, previous)
    intercept[InvalidPartitionException](table.dropPartition(InternalRow(start)))
    verify(admin, never()).dropPartition(any(), any(), anyBoolean())
    val spec = ResolvedPartitionSpec.fromPartitionValue("pt", previous).toPartitionSpec
    when(admin.dropPartition(path, spec, false))
      .thenReturn(CompletableFuture.completedFuture[Void](null))
    assert(table.dropPartition(InternalRow(start - 1)))
    verify(admin).dropPartition(path, spec, false)
  }

  test("never choose between equivalent physical encodings on drop") {
    Seq(
      (DataTypes.BOOLEAN(), "true", "TRUE", InternalRow(true)),
      (DataTypes.INT(), "1", "01", InternalRow(1)),
      (DataTypes.DOUBLE(), "0_0", "-0_0", InternalRow(0.0d)),
      (DataTypes.DOUBLE(), "Inf", "Infinity", InternalRow(Double.PositiveInfinity)),
      (DataTypes.DOUBLE(), "9_999999999999999E22", "1_0E23", InternalRow(1e23)),
      (DataTypes.FLOAT(), "1_23456792E8", "123456790", InternalRow(123456790f))
    ).foreach {
      case (dataType, first, second, id) =>
        val (table, admin) = tableWithPartitions(dataType, first, second)
        assert(table.partitionExists(id))
        intercept[InvalidPartitionException](
          table.listPartitionIdentifiers(Array.empty, InternalRow.empty))
        intercept[InvalidPartitionException](table.dropPartition(id))
        verify(admin, never()).dropPartition(any(), any(), anyBoolean())
    }
  }

  test("do not drop an ambiguous partition during a rolling upgrade") {
    val (table, admin) = tableWithPartitions(DataTypes.DATE(), "20454", "2026-01-01", "2026-01-02")
    assert(table.partitionExists(InternalRow(20454)))
    intercept[InvalidPartitionException] {
      table.listPartitionIdentifiers(Array.empty, InternalRow.empty)
    }
    val error = intercept[InvalidPartitionException](table.dropPartition(InternalRow(20454)))
    assert(error.getMessage.contains("20454") && error.getMessage.contains("2026-01-01"))
    verify(admin, never()).dropPartition(any(), any(), anyBoolean())
    assert(table.partitionExists(InternalRow(20455)))
  }

  test("reject invalid legacy dates and timestamps that Spark would truncate") {
    Seq(
      (DataTypes.TIMESTAMP_LTZ(6), "-62167273140000001"),
      (DataTypes.TIMESTAMP_LTZ(6), "253402354740000000"),
      (DataTypes.TIME(3), "24-00-00_000"),
      (DataTypes.DATE(), "bad_date"),
      (DataTypes.DATE(), "2026-02-30"),
      (DataTypes.DATE(), "20260230"),
      (DataTypes.TIMESTAMP(9), "2026-01-01-00-00-00_000000001")
    ).foreach {
      case (dataType, value) =>
        val (table, _) = tableWithPartitions(dataType, value)
        val error = intercept[InvalidPartitionException] {
          table.listPartitionIdentifiers(Array.empty, InternalRow.empty)
        }
        assert(error.getMessage.contains(value))
    }
  }
}
