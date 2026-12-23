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

package org.apache.fluss.spark.utils

import org.apache.fluss.metadata.LogFormat
import org.apache.fluss.row.{TimestampLtz, TimestampNtz}
import org.apache.fluss.types.{DataType, DataTypeChecks, DataTypeRoot}

import java.time.{LocalDate, ZoneOffset}
import java.util.concurrent.TimeUnit.{DAYS, SECONDS}

/** Maps physical timestamp partition names to the values that Spark reads from the rows. */
private[spark] object SparkTimestampPartition {
  val FirstWriterMicros: Long = DAYS.toMicros(LocalDate.of(1, 1, 1).toEpochDay)
  val LtzOffset: Long = SECONDS.toMicros(ZoneOffset.ofHoursMinutes(14, 59).getTotalSeconds)
  private val YearTwo = DAYS.toMicros(LocalDate.of(2, 1, 1).toEpochDay)
  private val YearThree = DAYS.toMicros(LocalDate.of(3, 1, 1).toEpochDay)

  // The Java writer used yyyy (year of era). LTZ can also reach UTC year -1 in the
  // last 14:59 hours of that year, which the formatter maps to the end of year 0002.
  def ambiguousYear(tpe: DataType, micros: Long): Boolean =
    (micros >= FirstWriterMicros && micros < YearTwo) ||
      (tpe.is(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE) &&
        micros >= YearThree - LtzOffset && micros < YearThree)

  def canPrune(tpe: DataType, micros: Long, equality: Boolean): Boolean = {
    if (micros < YearTwo || ambiguousYear(tpe, micros)) false
    else equality || !tpe.is(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE) || micros >= YearThree
  }

  def micros(value: AnyRef): Long = value match {
    case ts: TimestampNtz => ts.toEpochMicros
    case ts: TimestampLtz => ts.toEpochMicros
  }

  def storedMicros(tpe: DataType, format: LogFormat, micros: Long): Long = {
    val precision = DataTypeChecks.getPrecision(tpe)
    if (precision > 3) return micros
    val millis = Math.floorDiv(micros, 1000L)
    if (precision == 0 && format == LogFormat.ARROW) (millis / 1000) * 1000000L
    else millis * 1000L
  }

  // Older writers named the partition before serializing the timestamp. Arrow seconds
  // truncate milliseconds towards zero. Compact rows retain milliseconds even at precision 0.
  def bounds(tpe: DataType, format: LogFormat, value: AnyRef): (AnyRef, AnyRef) = {
    val millis = Math.floorDiv(micros(value), 1000L)
    val seconds = DataTypeChecks.getPrecision(tpe) == 0 && format == LogFormat.ARROW
    val first = if (seconds && millis <= 0) millis - 999 else millis
    val last = if (seconds && millis >= 0) millis + 999 else millis
    value match {
      case _: TimestampNtz =>
        (TimestampNtz.fromMillis(first), TimestampNtz.fromMillis(last, 999999))
      case _: TimestampLtz =>
        (TimestampLtz.fromEpochMillis(first), TimestampLtz.fromEpochMillis(last, 999999))
    }
  }
}
