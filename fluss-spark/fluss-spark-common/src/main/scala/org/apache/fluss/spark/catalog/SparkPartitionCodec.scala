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

package org.apache.fluss.spark.catalog

import org.apache.fluss.exception.InvalidPartitionException
import org.apache.fluss.metadata.{PartitionSpec, TableInfo}
import org.apache.fluss.row.{InternalRow => FlussRow, RowPartitionGetter, TimestampLtz, TimestampNtz}
import org.apache.fluss.spark.row.SparkAsFlussRow
import org.apache.fluss.types.{DataType, DataTypeRoot}
import org.apache.fluss.types.DataTypeRoot._
import org.apache.fluss.utils.PartitionUtils

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.types.StructType
import org.apache.spark.unsafe.types.UTF8String

import java.math.BigDecimal
import java.time.{LocalDate, ZoneOffset}
import java.util.concurrent.TimeUnit.{DAYS, SECONDS}
import java.util.regex.Pattern

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

/** Converts Spark partition identifiers and recognizes physical names written by older clients. */
final private[catalog] class SparkPartitionCodec(table: TableInfo, schema: StructType) {
  import SparkPartitionCodec._

  // Spark uses schema order, while Fluss uses PARTITIONED BY order.
  private val fields = schema.fieldNames.map(table.getRowType.getField)

  private val getter = new RowPartitionGetter(
    table.getRowType.project(schema.fieldNames.toList.asJava),
    table.getPartitionKeys)

  def encode(ident: InternalRow): PartitionSpec = {
    fields.indices.foreach {
      i =>
        fields(i).getType.getTypeRoot match {
          case TIMESTAMP_WITHOUT_TIME_ZONE | TIMESTAMP_WITH_LOCAL_TIME_ZONE
              if !hasUnambiguousYear(ident.getLong(i)) =>
            throw new InvalidPartitionException(
              s"Cannot encode timestamp partition '${fields(i).getName}' outside years 0001 to 9999 in UTC.")
          case _ =>
        }
    }
    getter.getResolvedPartitionSpec(new SparkAsFlussRow(schema).replace(ident)).toPartitionSpec
  }

  def lookupValues(names: Array[String], ident: InternalRow): Map[String, List[String]] = {
    val projection = new StructType(names.map(schema(_)))
    val row = new SparkAsFlussRow(projection).replace(ident)
    names.indices.map {
      i =>
        val name = names(i)
        val dataType = fields(schema.fieldIndex(name)).getType
        val value = FlussRow.createFieldGetter(dataType, i).getFieldOrNull(row)
        require(value != null, s"Partition key '$name' cannot be null")
        name -> physicalNames(value, dataType.getTypeRoot)
    }.toMap
  }

  def decode(spec: PartitionSpec): InternalRow = {
    val row = new GenericInternalRow(fields.length)
    fields.indices.foreach {
      i =>
        val field = fields(i)
        val value = spec.getSpecMap.get(field.getName)
        try {
          row.update(i, toSparkValue(value, field.getType))
        } catch {
          case NonFatal(e) =>
            throw new InvalidPartitionException(
              s"Cannot decode partition value '$value' for '${field.getName}' of type " +
                s"${field.getType} in ${table.getTablePath}: ${e.getMessage}")
        }
    }
    row
  }
}

private object SparkPartitionCodec {
  private val LegacyNumber = Pattern.compile("0|-?[1-9][0-9]*")
  private val MinDay = LocalDate.of(0, 1, 1).toEpochDay
  private val FirstWriterMicros = DAYS.toMicros(LocalDate.of(1, 1, 1).toEpochDay)
  private val EndDay = LocalDate.of(10000, 1, 1).toEpochDay
  private val LtzOffset = SECONDS.toMicros(ZoneOffset.ofHoursMinutes(14, 59).getTotalSeconds)

  // Fluss formats timestamps with yyyy (year of era), so year 0000 would alias 0001.
  private def hasUnambiguousYear(micros: Long): Boolean =
    micros >= FirstWriterMicros && micros < DAYS.toMicros(EndDay)

  // Older Spark DDL used raw Catalyst numbers.
  private def physicalNames(value: AnyRef, root: DataTypeRoot): List[String] = {
    val canonical = PartitionUtils.convertValueOfType(value, root)
    root match {
      case DATE | TIME_WITHOUT_TIME_ZONE => List(canonical, value.toString)
      case TIMESTAMP_WITHOUT_TIME_ZONE | TIMESTAMP_WITH_LOCAL_TIME_ZONE =>
        val micros = value match {
          case ts: TimestampNtz => ts.toEpochMicros
          case ts: TimestampLtz => ts.toEpochMicros
        }
        if (!hasUnambiguousYear(micros)) {
          return List(micros.toString)
        }
        // Older Rust writers only padded nonzero fractions, to 3 or 9 digits.
        val start = canonical.indexOf('_') + 1
        val legacy = (canonical.length - start) match {
          case 0 => canonical
          case n if n <= 3 => canonical.padTo(start + 3, '0')
          case _ => canonical.padTo(start + 9, '0')
        }
        List(canonical, micros.toString, legacy).distinct
      case FLOAT | DOUBLE if java.lang.Double.isFinite(value.asInstanceOf[Number].doubleValue()) =>
        val decimal = new BigDecimal(value.toString).stripTrailingZeros()
        if (decimal.signum() == 0) List(canonical, "0_0", "-0_0", "0", "-0").distinct
        else List(canonical, decimal.toPlainString.replace('.', '_')).distinct
      case _ => List(canonical)
    }
  }

  private def toSparkValue(value: String, dataType: DataType): Any = {
    val root = dataType.getTypeRoot
    root match {
      case STRING | CHAR => UTF8String.fromString(value)
      case DATE if LegacyNumber.matcher(value).matches() =>
        val days = value.toInt
        require(days >= MinDay && days < EndDay, "Date out of range")
        days
      case TIME_WITHOUT_TIME_ZONE if LegacyNumber.matcher(value).matches() =>
        val millis = value.toInt
        require(millis >= 0 && millis < DAYS.toMillis(1), "Time out of range")
        millis
      case TIMESTAMP_WITHOUT_TIME_ZONE | TIMESTAMP_WITH_LOCAL_TIME_ZONE
          if LegacyNumber.matcher(value).matches() =>
        val micros = value.toLong
        val offset = if (root == TIMESTAMP_WITH_LOCAL_TIME_ZONE) LtzOffset else 0L
        require(
          micros >= DAYS.toMicros(MinDay) - offset && micros < DAYS.toMicros(EndDay) + offset,
          "Timestamp out of range")
        micros
      case _ =>
        val parsed = PartitionUtils.parseValueOfType(value, root)
        require(physicalNames(parsed, root).contains(value), "Invalid partition encoding")
        parsed match {
          case ts: TimestampNtz =>
            require(ts.getNanoOfMillisecond % 1000 == 0, "Sub-microsecond timestamp")
            ts.toEpochMicros
          case ts: TimestampLtz =>
            require(ts.getNanoOfMillisecond % 1000 == 0, "Sub-microsecond timestamp")
            ts.toEpochMicros
          // Spark compares signed zeros as equal, but their row hashes differ.
          case n: java.lang.Float if n == 0.0f => 0.0f
          case n: java.lang.Double if n == 0.0d => 0.0d
          case _ => parsed
        }
    }
  }
}
