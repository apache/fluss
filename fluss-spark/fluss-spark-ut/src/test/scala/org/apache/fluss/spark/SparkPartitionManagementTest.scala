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
import org.apache.fluss.exception.InvalidPartitionException
import org.apache.fluss.metadata.{PartitionInfo, PartitionSpec, ResolvedPartitionSpec, Schema, TableDescriptor, TableInfo, TablePath}
import org.apache.fluss.types.{DataType, DataTypes}

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.unsafe.types.UTF8String
import org.mockito.ArgumentMatchers.{any, anyBoolean, eq => eqTo}
import org.mockito.Mockito.{mock, never, times, verify, when}
import org.scalatest.funsuite.AnyFunSuite

import java.util.concurrent.CompletableFuture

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
    (new SparkTable(path, info, new Configuration(), admin), admin)
  }

  test("legacy Spark partition identifiers retain their physical names on drop") {
    Seq(
      (DataTypes.DATE(), "20454", InternalRow(20454)),
      (DataTypes.TIMESTAMP(6), "-1", InternalRow(-1L)),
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

  test("year zero must not resolve to a year one timestamp partition") {
    val (table, admin) = tableWithPartitions(DataTypes.TIMESTAMP(6), "0001-01-01-00-00-00_")
    val yearZero = InternalRow(-62167219200000000L)
    assert(!table.partitionExists(yearZero))
    assert(!table.dropPartition(yearZero))
    intercept[InvalidPartitionException] {
      table.createPartition(yearZero, java.util.Collections.emptyMap())
    }
    verify(admin, never()).dropPartition(any(), any(), anyBoolean())
    verify(admin, never()).createPartition(any(), any(), anyBoolean())
  }

  test("signed zeros cannot be disambiguated in Spark") {
    val (table, admin) = tableWithPartitions(DataTypes.DOUBLE(), "0_0", "-0_0")
    intercept[InvalidPartitionException](
      table.listPartitionIdentifiers(Array.empty, InternalRow.empty))
    intercept[InvalidPartitionException](table.dropPartition(InternalRow(0.0d)))
    verify(admin, never()).dropPartition(any(), any(), anyBoolean())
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
