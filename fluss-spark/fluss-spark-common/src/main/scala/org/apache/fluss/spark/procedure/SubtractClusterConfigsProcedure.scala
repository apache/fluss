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

import org.apache.fluss.config.cluster.AlterConfigOpType

import org.apache.spark.sql.connector.catalog.TableCatalog

/**
 * Procedure to subtract (remove) values from collection-type cluster configurations dynamically.
 *
 * This procedure removes values from existing collection configurations. For list-type
 * configurations, SUBTRACT removes the exact list value. For map-type configurations, SUBTRACT
 * removes the entry by map key: the supplied value must still be a valid `key:value` pair, but only
 * the key is used to find the entry to remove. The SUBTRACT operation only works on collection
 * configurations (e.g., `security.sasl.plain.credentials`). If the collection becomes empty after
 * subtraction, the configuration key is removed entirely. The changes are:
 *   - Validated by the CoordinatorServer before persistence
 *   - Persisted in ZooKeeper for durability
 *   - Applied to all relevant servers (Coordinator and TabletServers)
 *   - Survive server restarts
 *
 * Usage examples:
 * {{{
 * -- Remove user "bob" from the SASL credentials map. For map configs, only "bob" is matched.
 * CALL sys.subtract_cluster_configs(
 *   config_pairs => array('security.sasl.plain.credentials', 'bob:any-secret'))
 *
 * -- Remove multiple key-value pairs at once
 * CALL sys.subtract_cluster_configs(
 *   config_pairs => array(
 *     'security.sasl.plain.credentials', 'bob:bob-secret',
 *     'security.sasl.plain.credentials', 'alice:alice-secret'))
 * }}}
 *
 * `config_pairs` constraints, checked before any cluster change:
 *   - the array is non-null and non-empty, with an even length of `(key, value)` pairs
 *   - no element is null
 *   - each key is trimmed and must be non-empty
 *   - each value is non-null and is not trimmed; an empty value is sent to the server, which
 *     rejects a value it cannot parse
 *
 * The call returns one row. Its `result` column summarizes every pair, for example
 * `Successfully subtracted 1 configuration: security.sasl.plain.credentials=bob:any-secret.`
 *
 * Note: SUBTRACT operations are only supported for list-type or map-type configuration keys. The
 * server will reject the change if the configuration key is not a collection type. Subtracting a
 * list value or map key that does not exist in the collection is a no-op.
 */
class SubtractClusterConfigsProcedure(tableCatalog: TableCatalog)
  extends CollectionClusterConfigsProcedure(tableCatalog) {

  override protected def opType: AlterConfigOpType = AlterConfigOpType.SUBTRACT

  override protected def successVerb: String = "subtracted"

  override protected def failureVerb: String = "subtract"

  override def description(): String = {
    "Subtract values from collection-type cluster configurations dynamically."
  }
}

object SubtractClusterConfigsProcedure {

  def builder(): ProcedureBuilder = {
    new BaseProcedure.Builder[SubtractClusterConfigsProcedure]() {
      override protected def doBuild(): SubtractClusterConfigsProcedure = {
        new SubtractClusterConfigsProcedure(getTableCatalog)
      }
    }
  }
}
