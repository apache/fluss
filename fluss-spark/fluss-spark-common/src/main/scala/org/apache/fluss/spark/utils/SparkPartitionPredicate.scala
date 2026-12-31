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

import org.apache.fluss.client.admin.Admin
import org.apache.fluss.exception.{InvalidPartitionException, UnknownServerException}
import org.apache.fluss.metadata.{PartitionInfo, TableInfo}
import org.apache.fluss.predicate.{PartitionPredicateVisitor, Predicate => FlussPredicate, PredicateBuilder}
import org.apache.fluss.row.GenericRow
import org.apache.fluss.spark.catalog.SparkPartitionCodec
import org.apache.fluss.types.{DataTypeFamily, RowType}
import org.apache.fluss.utils.PartitionUtils

import org.apache.spark.sql.connector.expressions.filter.Predicate

import java.time.DateTimeException
import java.util.concurrent.ExecutionException

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** Extracts a partition-key predicate and prunes the partition list at planning time. */
object SparkPartitionPredicate {

  def extract(
      tableInfo: TableInfo,
      predicates: Seq[Predicate]): (Seq[Predicate], Option[FlussPredicate]) = {
    val partitionKeys = tableInfo.getPartitionKeys
    if (partitionKeys.isEmpty) {
      return (predicates, None)
    }

    val rowType = PartitionUtils.partitionRowType(tableInfo)
    val onlyPartitionKeys = new PartitionPredicateVisitor(partitionKeys)
    val converter =
      new SparkPredicateConverter(rowType, Some(tableInfo.getTableConfig.getLogFormat))

    val flussPredicates =
      predicates.map(sparkPredicate => (sparkPredicate, converter.convert(sparkPredicate)))

    val (partitionPairs, nonPartitionPairs) = flussPredicates.partition {
      case (_, predicateOpt) =>
        predicateOpt.exists(_.visit(onlyPartitionKeys))
    }

    val nonPartitionPredicates = nonPartitionPairs.map(_._1)
    val partitionPredicate = partitionPairs.flatMap(_._2) match {
      case Seq() => None
      case Seq(single) => Some(single)
      case many => Some(PredicateBuilder.and(many.asJava))
    }

    (nonPartitionPredicates, partitionPredicate)
  }

  // A server that evaluates the predicate parses every key, including old Spark numeric
  // dates. With an older server the same parsing happens in the Java client instead.
  private[spark] def tryList(
      admin: Admin,
      tableInfo: TableInfo,
      predicate: FlussPredicate): Either[ExecutionException, Seq[PartitionInfo]] = {
    try {
      Right(admin.listPartitionInfosByPredicate(tableInfo, predicate, false).get().asScala.toSeq)
    } catch {
      case e: ExecutionException if isPartitionParseFailure(e.getCause) => Left(e)
    }
  }

  private def isPartitionParseFailure(cause: Throwable): Boolean = cause match {
    case e: UnknownServerException =>
      Option(e.getMessage).exists(_.contains("Failed to parse partition '"))
    case _: NumberFormatException | _: DateTimeException | _: IndexOutOfBoundsException => true
    case e: IllegalArgumentException =>
      Option(e.getMessage).exists(_.startsWith("Invalid boolean partition value"))
    case _ => false
  }

  private[spark] def listMatching(
      admin: Admin,
      tableInfo: TableInfo,
      predicate: FlussPredicate): Seq[PartitionInfo] = {
    tryList(admin, tableInfo, predicate) match {
      case Right(partitions) => partitions
      case Left(error) =>
        val rowType = PartitionUtils.partitionRowType(tableInfo)
        // Only temporal keys can have a legacy Spark encoding that Fluss cannot parse.
        if (!rowType.getFields.asScala.exists(_.getType.is(DataTypeFamily.DATETIME))) throw error
        val partitions = admin.listPartitionInfos(tableInfo.getTablePath).get().asScala
        partitions.filter {
          partition =>
            val values = partition.getResolvedPartitionSpec.getPartitionValues
            val row =
              try {
                partitionRow(values.asScala.toSeq, rowType)
              } catch {
                case NonFatal(e) =>
                  throw new InvalidPartitionException(
                    s"Failed to parse partition '${partition.getPartitionName}' of table '${tableInfo.getTablePath}': ${e.getMessage}")
                    .initCause(e)
              }
            predicate.test(row)
        }.toSeq
    }
  }

  private def partitionRow(values: Seq[String], rowType: RowType): GenericRow = {
    val row = new GenericRow(values.size)
    values.indices.foreach {
      i =>
        row.setField(
          i,
          SparkPartitionCodec.parsePartitionValue(values(i), rowType.getTypeAt(i).getTypeRoot))
    }
    row
  }

  /**
   * Tests whether a partition (described by its ordered partition values) matches the given
   * predicate. Returns true when no predicate is provided.
   */
  def matchesPartition(
      tableInfo: TableInfo,
      partitionValues: Seq[String],
      partitionPredicate: Option[FlussPredicate]): Boolean =
    partitionPredicate match {
      case None => true
      case Some(_) if partitionValues.isEmpty => true
      case Some(predicate) =>
        val rowType = PartitionUtils.partitionRowType(tableInfo)
        predicate.test(partitionRow(partitionValues, rowType))
    }
}
