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
import org.apache.fluss.metadata.{LogFormat, PartitionSpec, TableInfo}
import org.apache.fluss.row.{InternalRow => FlussRow, RowPartitionGetter, TimestampLtz, TimestampNtz}
import org.apache.fluss.spark.row.SparkAsFlussRow
import org.apache.fluss.spark.utils.SparkTimestampPartition
import org.apache.fluss.spark.utils.SparkTimestampPartition.{micros => timestampMicros, FirstWriterMicros, LtzOffset}
import org.apache.fluss.types.{DataField, DataType, DataTypeChecks, DataTypeFamily, DataTypeRoot}
import org.apache.fluss.types.DataTypeRoot._
import org.apache.fluss.utils.PartitionUtils

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.types.StructType
import org.apache.spark.unsafe.types.UTF8String

import java.math.BigDecimal
import java.time.LocalDate
import java.util.concurrent.TimeUnit.DAYS
import java.util.regex.Pattern

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

/** Converts Spark partition identifiers and recognizes physical names written by older clients. */
final private[catalog] class SparkPartitionCodec(table: TableInfo, schema: StructType) {
  import SparkPartitionCodec._

  // Spark uses schema order, while Fluss uses PARTITIONED BY order.
  private val fields = schema.fieldNames.map(table.getRowType.getField)
  private val format = table.getTableConfig.getLogFormat

  private val getter = new RowPartitionGetter(
    table.getRowType.project(schema.fieldNames.toList.asJava),
    table.getPartitionKeys)

  private def validate(names: Array[String], ident: InternalRow, creating: Boolean): Unit = {
    require(names.length == ident.numFields, "Expected one value per partition field")
    names.indices.foreach {
      i =>
        val name = names(i)
        // Fluss getters for NOT NULL columns skip the null check. A Spark NULL would read as 0.
        if (ident.isNullAt(i)) {
          throw new InvalidPartitionException(s"Partition key '$name' cannot be null")
        }
        val field = fields(schema.fieldIndex(name))
        val root = field.getType.getTypeRoot
        root match {
          case DATE | TIME_WITHOUT_TIME_ZONE => checkRange(root, ident.getInt(i))
          case TIMESTAMP_WITHOUT_TIME_ZONE | TIMESTAMP_WITH_LOCAL_TIME_ZONE =>
            val micros = ident.getLong(i)
            if (creating) validateTimestamp(field, micros)
            else {
              checkRange(root, micros)
              if (SparkTimestampPartition.storedMicros(field.getType, format, micros) != micros) {
                throw new InvalidPartitionException(
                  s"Partition value $micros microseconds cannot be represented by '$name' (${field.getType}).")
              }
            }
          case _ =>
        }
    }
  }

  def encode(ident: InternalRow): PartitionSpec = {
    validate(schema.fieldNames, ident, creating = true)
    getter.getResolvedPartitionSpec(new SparkAsFlussRow(schema).replace(ident)).toPartitionSpec
  }

  def lookupValues(names: Array[String], ident: InternalRow): Map[String, PartitionValue] = {
    validate(names, ident, creating = false)
    val row = new SparkAsFlussRow(new StructType(names.map(schema(_)))).replace(ident)
    names.indices.map {
      i =>
        val name = names(i)
        val dataType = fields(schema.fieldIndex(name)).getType
        val value = FlussRow.createFieldGetter(dataType, i).getFieldOrNull(row)
        name -> new PartitionValue(dataType, value, format)
    }.toMap
  }

  def validateDrop(spec: PartitionSpec): Unit = {
    fields.foreach {
      field =>
        val raw = spec.getSpecMap.get(field.getName)
        if (field.getType.is(DataTypeFamily.TIMESTAMP) && !LegacyNumber.matcher(raw).matches()) {
          val micros = decodeField(field, raw).asInstanceOf[Long]
          if (SparkTimestampPartition.ambiguousYear(field.getType, micros)) {
            throw new InvalidPartitionException(
              s"Timestamp partition '$raw' has an ambiguous year. Verify it with Fluss Admin before dropping it.")
          }
          if (SparkTimestampPartition.storedMicros(field.getType, format, micros) != micros) {
            throw new InvalidPartitionException(
              s"Partition '$raw' may not match its stored timestamp. Verify it with Fluss Admin before dropping it.")
          }
        }
    }
  }

  def decode(spec: PartitionSpec): InternalRow = {
    val row = new GenericInternalRow(fields.length)
    fields.indices.foreach {
      i =>
        val field = fields(i)
        val value = decodeField(field, spec.getSpecMap.get(field.getName))
        if (field.getType.is(DataTypeFamily.TIMESTAMP)) {
          row.setLong(
            i,
            SparkTimestampPartition.storedMicros(field.getType, format, value.asInstanceOf[Long]))
        } else row.update(i, value)
    }
    row
  }

  private def decodeField(field: DataField, value: String): Any =
    try {
      toSparkValue(value, field.getType.getTypeRoot)
    } catch {
      case NonFatal(e) =>
        throw new InvalidPartitionException(
          s"Cannot decode partition value '$value' for '${field.getName}' of type " +
            s"${field.getType} in ${table.getTablePath}: ${e.getMessage}")
    }
}

private[spark] object SparkPartitionCodec {
  private val LegacyNumber = Pattern.compile("0|-?[1-9][0-9]*")
  private val MinDay = LocalDate.of(0, 1, 1).toEpochDay
  private val EndDay = LocalDate.of(10000, 1, 1).toEpochDay

  // Fluss formats timestamps with yyyy (year of era), so year 0000 would alias 0001.
  def validateTimestamp(field: DataField, micros: Long): Unit = {
    if (micros < FirstWriterMicros || micros >= DAYS.toMicros(EndDay)) {
      throw new InvalidPartitionException(
        s"Cannot encode timestamp partition '${field.getName}' outside years 0001 to 9999 in UTC.")
    }
    val precision = DataTypeChecks.getPrecision(field.getType)
    if (precision < 6 && micros % math.pow(10, 6 - precision).toLong != 0) {
      throw new InvalidPartitionException(
        s"Partition value $micros microseconds exceeds the precision of '${field.getName}' (${field.getType}).")
    }
  }

  private def checkRange(root: DataTypeRoot, value: Long): Unit = {
    val valid = root match {
      case DATE => value >= MinDay && value < EndDay
      case TIME_WITHOUT_TIME_ZONE => value >= 0 && value < DAYS.toMillis(1)
      case TIMESTAMP_WITHOUT_TIME_ZONE | TIMESTAMP_WITH_LOCAL_TIME_ZONE =>
        val offset = if (root == TIMESTAMP_WITH_LOCAL_TIME_ZONE) LtzOffset else 0L
        value >= DAYS.toMicros(MinDay) - offset && value < DAYS.toMicros(EndDay) + offset
      case _ => throw new IllegalArgumentException(s"Expected a temporal type, got $root")
    }
    if (!valid) {
      throw new InvalidPartitionException(s"Partition value $value out of range for $root")
    }
  }

  // Older Spark DDL wrote the Catalyst day, millisecond or microsecond count directly.
  def parsePartitionValue(raw: String, root: DataTypeRoot): AnyRef = root match {
    case DATE | TIME_WITHOUT_TIME_ZONE | TIMESTAMP_WITHOUT_TIME_ZONE |
        TIMESTAMP_WITH_LOCAL_TIME_ZONE if LegacyNumber.matcher(raw).matches() =>
      val n = raw.toLong
      checkRange(root, n)
      root match {
        case TIMESTAMP_WITHOUT_TIME_ZONE => TimestampNtz.fromMicros(n)
        case TIMESTAMP_WITH_LOCAL_TIME_ZONE => TimestampLtz.fromEpochMicros(n)
        case _ => Int.box(n.toInt)
      }
    case _ => PartitionUtils.parseValueOfType(raw, root)
  }

  final class PartitionValue(dataType: DataType, val literal: AnyRef, format: LogFormat) {
    private val root = dataType.getTypeRoot
    private val timestamp = dataType.is(DataTypeFamily.TIMESTAMP)

    // An empty list means that the physical spellings cannot be enumerated reliably.
    val names: List[String] = root match {
      case BOOLEAN | TINYINT | SMALLINT | INTEGER | BIGINT | FLOAT | DOUBLE => Nil
      case _ if timestamp =>
        val precision = DataTypeChecks.getPrecision(dataType)
        if (precision <= 3 || precision > 6) Nil else physicalNames(literal, root)
      case _ => physicalNames(literal, root)
    }

    def matches(raw: String): Boolean = {
      if (names.nonEmpty) names.contains(raw)
      else {
        try {
          if (timestamp) {
            val parsed = parsePartitionValue(raw, root)
            val stored =
              SparkTimestampPartition.storedMicros(dataType, format, timestampMicros(parsed))
            stored == timestampMicros(literal) && physicalNames(parsed, root).contains(raw)
          } else normalizeZero(literal).equals(normalizeZero(parseNumberOrBoolean(raw, root)))
        } catch {
          case NonFatal(_) => false
        }
      }
    }
  }

  private def physicalNames(value: AnyRef, root: DataTypeRoot): List[String] = {
    val encoded = PartitionUtils.convertValueOfType(value, root)
    root match {
      case DATE | TIME_WITHOUT_TIME_ZONE => List(encoded, value.toString)
      case TIMESTAMP_WITHOUT_TIME_ZONE | TIMESTAMP_WITH_LOCAL_TIME_ZONE =>
        val micros = timestampMicros(value)
        if (micros < DAYS.toMicros(MinDay) || micros >= DAYS.toMicros(EndDay)) {
          return List(micros.toString)
        }
        // Rust writes the proleptic year, unlike the Java writer's year of era.
        val canonical = if (micros < FirstWriterMicros) "0000" + encoded.substring(4) else encoded
        // Older Rust writers only padded nonzero fractions, to 3 or 9 digits.
        val start = canonical.indexOf('_') + 1
        val legacy = (canonical.length - start) match {
          case 0 => canonical
          case n if n <= 3 => canonical.padTo(start + 3, '0')
          case _ => canonical.padTo(start + 9, '0')
        }
        List(canonical, micros.toString, legacy).distinct
      case _ => List(encoded)
    }
  }

  private val DecimalName = Pattern.compile("-?[0-9]+(?:_[0-9]+)?(?:[Ee]-?[0-9]{1,3})?")

  private def parseNumberOrBoolean(raw: String, root: DataTypeRoot): AnyRef = {
    val parsed = PartitionUtils.parseValueOfType(raw, root)
    if (
      (root == FLOAT || root == DOUBLE) && raw != PartitionUtils.convertValueOfType(parsed, root)
      && raw != parsed.toString
    ) {
      val n = parsed.asInstanceOf[Number].doubleValue()
      require(
        java.lang.Double.isFinite(n) && DecimalName.matcher(raw).matches(),
        "Invalid floating-point encoding")
      // At powers of two the rounding interval is asymmetric. A shortest round-tripping
      // decimal can be the farther of the two adjacent decimals at its printed precision.
      val decimal = new BigDecimal(raw.replace('_', '.')).stripTrailingZeros()
      val error = new BigDecimal(n).subtract(decimal).abs()
      require(error.compareTo(decimal.ulp()) < 0, "Lossy floating-point encoding")
    }
    parsed
  }

  private def normalizeZero(value: AnyRef): AnyRef = value match {
    case n: java.lang.Float if n == 0.0f => Float.box(0.0f)
    case n: java.lang.Double if n == 0.0d => Double.box(0.0d)
    case _ => value
  }

  private def toSparkValue(raw: String, root: DataTypeRoot): Any = root match {
    case STRING | CHAR => UTF8String.fromString(raw)
    case BOOLEAN | TINYINT | SMALLINT | INTEGER | BIGINT | FLOAT | DOUBLE =>
      normalizeZero(parseNumberOrBoolean(raw, root))
    case _ =>
      val parsed = parsePartitionValue(raw, root)
      require(physicalNames(parsed, root).contains(raw), "Invalid partition encoding")
      parsed match {
        case ts: TimestampNtz =>
          require(ts.getNanoOfMillisecond % 1000 == 0, "Sub-microsecond timestamp")
          ts.toEpochMicros
        case ts: TimestampLtz =>
          require(ts.getNanoOfMillisecond % 1000 == 0, "Sub-microsecond timestamp")
          ts.toEpochMicros
        case n: Integer =>
          checkRange(root, n.longValue())
          n
        case _ => parsed
      }
  }
}
