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
import org.apache.fluss.metadata.{PartitionInfo, PartitionSpec}

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.catalog.SupportsPartitionManagement
import org.apache.spark.sql.types.StructType

import java.util

import scala.collection.JavaConverters._
import scala.collection.mutable

trait SupportsFlussPartitionManagement extends AbstractSparkTable with SupportsPartitionManagement {

  override def partitionSchema(): StructType = _partitionSchema

  private lazy val codec = new SparkPartitionCodec(tableInfo, partitionSchema())

  override def createPartition(ident: InternalRow, properties: util.Map[String, String]): Unit =
    admin.createPartition(tableInfo.getTablePath, codec.encode(ident), false).get()

  override def partitionExists(ident: InternalRow): Boolean =
    matchingPartitions(partitionSchema().fieldNames, ident).hasNext

  override def dropPartition(ident: InternalRow): Boolean = {
    val matches = matchingPartitions(partitionSchema().fieldNames, ident)
    if (!matches.hasNext) {
      return false
    }
    val target = matches.next()
    if (matches.hasNext) {
      ambiguousPartition(target, matches.next())
    }
    admin.dropPartition(tableInfo.getTablePath, target.getPartitionSpec, false).get()
    true
  }

  override def replacePartitionMetadata(
      ident: InternalRow,
      properties: util.Map[String, String]): Unit = {
    throw new UnsupportedOperationException("Replacing partition metadata is not supported")
  }

  override def loadPartitionMetadata(ident: InternalRow): util.Map[String, String] = {
    throw new UnsupportedOperationException("Loading partition is not supported")
  }

  override def listPartitionIdentifiers(
      names: Array[String],
      ident: InternalRow): Array[InternalRow] = {
    val matches = mutable.LinkedHashMap.empty[InternalRow, PartitionInfo]
    matchingPartitions(names, ident).foreach {
      partition =>
        val row = codec.decode(partition.getPartitionSpec)
        matches.put(row, partition).foreach(previous => ambiguousPartition(previous, partition))
    }
    matches.keys.toArray
  }

  private def ambiguousPartition(first: PartitionInfo, second: PartitionInfo): Nothing =
    throw new InvalidPartitionException(
      s"Partitions '${first.getPartitionName}' and '${second.getPartitionName}' " +
        s"of ${tableInfo.getTablePath} have the same Spark partition identifier.")

  private def matchingPartitions(
      names: Array[String],
      ident: InternalRow): Iterator[PartitionInfo] = {
    require(names.length == ident.numFields, "Expected one value per partition field")
    val path = tableInfo.getTablePath
    if (names.isEmpty) {
      return admin.listPartitionInfos(path).get().asScala.iterator
    }

    // Match the registered strings before decoding. Parsing can be lossy, and an unrelated
    // partition may have higher precision than Spark can represent.
    val candidates = codec.lookupValues(names, ident)
    val (exact, aliases) = candidates.partition(_._2.size == 1)
    val fixed = exact.map { case (key, values) => key -> values.head }

    // Push down all exact fields and at most one multi-valued field. This avoids a Cartesian
    // product of RPCs for tables with several legacy partition keys.
    val filters = if (aliases.isEmpty) {
      Iterator.single(fixed)
    } else {
      val (name, values) = aliases.minBy(_._2.size)
      values.iterator.map(value => fixed + (name -> value))
    }
    filters.flatMap {
      filter =>
        admin
          .listPartitionInfos(path, new PartitionSpec(filter.asJava))
          .get()
          .asScala
          .iterator
          .filter {
            partition =>
              val raw = partition.getPartitionSpec.getSpecMap
              filter.forall { case (key, value) => raw.get(key) == value } &&
              aliases.forall { case (key, values) => values.contains(raw.get(key)) }
          }
    }
  }
}
