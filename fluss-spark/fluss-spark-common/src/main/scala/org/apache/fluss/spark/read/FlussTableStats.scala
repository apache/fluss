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

package org.apache.fluss.spark.read

import org.apache.fluss.config.Configuration
import org.apache.fluss.metadata.{ChangelogImage, TableInfo, TablePath}
import org.apache.fluss.spark.SparkFlussConf
import org.apache.fluss.spark.utils.FlussConnectionCache

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.LocalScan
import org.apache.spark.sql.types.{LongType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import scala.util.control.NonFatal

/** Answers a pushed-down `COUNT(*)` from the table row count, without reading any data. */
case class FlussCountScan(tablePath: TablePath, rowCount: Long) extends LocalScan {

  override def readSchema(): StructType =
    new StructType().add("count(*)", LongType, nullable = false)

  override def rows(): Array[InternalRow] = Array(InternalRow(rowCount))

  override def description(): String = s"FlussScan: [$tablePath], Type: [Count]"
}

private[read] object FlussTableStats extends Logging {

  /**
   * The number of rows a full batch read of the table returns, or None if Fluss cannot tell
   * exactly. The servers count only the rows they hold themselves, which is not what a read returns
   * when rows live in the lake, or when the read covers a time range or skips the log.
   */
  def exactRowCount(
      tableInfo: TableInfo,
      options: CaseInsensitiveStringMap,
      flussConfig: Configuration): Option[Long] = {
    val tableConfig = tableInfo.getTableConfig
    // Primary key tables with row TTL or WAL changelog image maintain no row count.
    val unsupported = tableConfig.isDataLakeEnabled ||
      FlussOffsetInitializers.isIncrementalRead(options) ||
      (tableInfo.hasPrimaryKey && (flussConfig.get(SparkFlussConf.READ_OPTIMIZED_OPTION) ||
        tableConfig.getKvTTL.isPresent ||
        tableConfig.getChangelogImage == ChangelogImage.WAL))
    if (unsupported) {
      None
    } else {
      val lease = FlussConnectionCache.acquire(flussConfig)
      try {
        Some(lease.connection.getAdmin.getTableStats(tableInfo.getTablePath).get().getRowCount)
      } catch {
        // The row count only saves work, so a table or server that cannot serve it (e.g. created
        // before row counts existed) must not fail a query that a plain scan can answer.
        case NonFatal(e) =>
          logInfo(s"No row count for table ${tableInfo.getTablePath}: ${e.getMessage}")
          None
      } finally {
        lease.close()
      }
    }
  }
}
