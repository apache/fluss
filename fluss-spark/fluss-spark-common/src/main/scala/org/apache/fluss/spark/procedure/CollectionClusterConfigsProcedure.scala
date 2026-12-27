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

package org.apache.fluss.spark.procedure

import org.apache.fluss.config.cluster.{AlterConfig, AlterConfigOpType}

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.catalog.TableCatalog
import org.apache.spark.sql.types.{DataTypes, Metadata, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Base procedure for modifying collection-type cluster configurations.
 *
 * APPEND and SUBTRACT share the same `config_pairs` argument, validation, and result shape as
 * [[SetClusterConfigsProcedure]]. The server accepts these operations only for list-typed or
 * map-typed keys.
 *
 * @param tableCatalog
 *   the Spark catalog that owns this procedure
 */
abstract class CollectionClusterConfigsProcedure(tableCatalog: TableCatalog)
  extends BaseProcedure(tableCatalog) {

  /** The Admin API operation applied to each configuration pair. */
  protected def opType: AlterConfigOpType

  /** Past-tense verb used in the success summary, for example `appended`. */
  protected def successVerb: String

  /** Infinitive verb used in the failure message, for example `append`. */
  protected def failureVerb: String

  override def parameters(): Array[ProcedureParameter] = {
    CollectionClusterConfigsProcedure.PARAMETERS
  }

  override def outputType(): StructType = {
    CollectionClusterConfigsProcedure.OUTPUT_TYPE
  }

  override def call(args: InternalRow): Array[InternalRow] = {
    alterConfigs(parseConfigPairs(args))
  }

  /**
   * Reads `config_pairs` and rejects invalid arguments before any cluster change.
   *
   * Null elements, an odd length, and an empty key are all rejected here so `alterConfigs` only
   * applies pairs that already satisfy the constraints.
   */
  private def parseConfigPairs(args: InternalRow): Array[(String, String)] = {
    if (args.numFields == 0 || args.isNullAt(0)) {
      throw new IllegalArgumentException(
        "config_pairs cannot be null or empty. " +
          "Please specify valid configuration pairs.")
    }

    val pairsArray = args.getArray(0)
    val numElements = pairsArray.numElements()
    if (numElements == 0) {
      throw new IllegalArgumentException(
        "config_pairs cannot be null or empty. " +
          "Please specify valid configuration pairs.")
    }
    if (numElements % 2 != 0) {
      throw new IllegalArgumentException(
        "config_pairs must be set in pairs (key, value). " +
          "Please specify valid configuration pairs.")
    }

    (0 until numElements by 2).map {
      i =>
        if (pairsArray.isNullAt(i) || pairsArray.isNullAt(i + 1)) {
          val position = if (pairsArray.isNullAt(i)) i else i + 1
          throw new IllegalArgumentException(
            s"config_pairs contains a null element at position $position. " +
              "Please specify valid configuration key/value pairs.")
        }
        val configKey = pairsArray.getUTF8String(i).toString.trim
        if (configKey.isEmpty) {
          throw new IllegalArgumentException(
            "Config key cannot be null or empty. " +
              "Please specify a valid configuration key.")
        }
        // Values are not trimmed. Empty is allowed here and checked by the server.
        val configValue = pairsArray.getUTF8String(i + 1).toString
        (configKey, configValue)
    }.toArray
  }

  private def alterConfigs(configPairs: Array[(String, String)]): Array[InternalRow] = {
    val configList = new java.util.ArrayList[AlterConfig]()
    for ((configKey, configValue) <- configPairs) {
      configList.add(new AlterConfig(configKey, configValue, opType))
    }

    try {
      admin.alterClusterConfigs(configList).get()
    } catch {
      case e: Exception =>
        throw new RuntimeException(s"Failed to $failureVerb cluster config: ${e.getMessage}", e)
    }

    val count = configPairs.length
    val noun = if (count == 1) "configuration" else "configurations"
    val assignments = configPairs.map { case (key, value) => s"$key=$value" }.mkString(", ")
    Array(
      newInternalRow(
        UTF8String.fromString(s"Successfully $successVerb $count $noun: $assignments.")))
  }
}

object CollectionClusterConfigsProcedure {

  private[procedure] val PARAMETERS: Array[ProcedureParameter] = Array(
    ProcedureParameter.required("config_pairs", DataTypes.createArrayType(DataTypes.StringType))
  )

  private[procedure] val OUTPUT_TYPE: StructType = new StructType(
    Array(new StructField("result", DataTypes.StringType, nullable = false, Metadata.empty))
  )
}
