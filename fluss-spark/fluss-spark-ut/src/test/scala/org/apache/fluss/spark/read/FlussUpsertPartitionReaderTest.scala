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

import org.apache.fluss.client.table.scanner.ScanRecord
import org.apache.fluss.client.table.scanner.log.ScanRecords
import org.apache.fluss.metadata.{TableBucket, TableBucketSnapshot}
import org.apache.fluss.record.ChangeType
import org.apache.fluss.row.GenericRow

import org.scalatest.funsuite.AnyFunSuite

import java.util.Collections

import scala.collection.JavaConverters._

/** Checks bounded log reads with controlled poll boundaries. */
class FlussUpsertPartitionReaderTest extends AnyFunSuite {

  private val bucket = new TableBucket(1L, 2L, 0)
  private val partition =
    FlussUpsertInputPartition(bucket, TableBucketSnapshot.NO_SNAPSHOT_ID, 0L, 5L)

  private def record(offset: Long): ScanRecord =
    new ScanRecord(offset, offset * 10, ChangeType.INSERT, GenericRow.of(Long.box(offset)))

  private def batch(consumed: Long, rows: ScanRecord*): ScanRecords =
    new ScanRecords(
      Collections.singletonMap(bucket, rows.asJava),
      Collections.singletonMap[TableBucket, java.lang.Long](bucket, consumed))

  test("timeouts and partial progress do not end a scan before the final empty batch") {
    val polls = Iterator(ScanRecords.EMPTY, batch(1), batch(2), batch(4, record(2)), batch(5))
    val rows = FlussUpsertPartitionReader.collectLogRecords(partition, () => polls.next())
    assert(rows.toList == List(record(2)))
    assert(!polls.hasNext)
  }

  test("a poll past the stopping offset retains exactly the in-range records") {
    val polls = Iterator(batch(7, record(0), record(3), record(5), record(6)))
    val rows = FlussUpsertPartitionReader.collectLogRecords(partition, () => polls.next())
    assert(rows.toList == List(record(0), record(3)))
  }

  test("a time window filters records before a trailing empty batch advances the offset") {
    val polls = Iterator(batch(5, record(0), record(1), record(2)))
    val window = partition.copy(timeRange = Some(FlussTimeRange(10, 30)))
    val rows = FlussUpsertPartitionReader.collectLogRecords(window, () => polls.next())
    assert(rows.toList == List(record(1), record(2)))
  }
}
