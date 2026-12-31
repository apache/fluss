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
 * Procedure to append values to collection-type cluster configurations dynamically.
 *
 * This procedure appends new values to existing list-type or map-type configurations. The APPEND
 * operation only works on collection configurations (e.g., `security.sasl.plain.credentials`). The
 * changes are:
 *   - Validated by the CoordinatorServer before persistence
 *   - Persisted in ZooKeeper for durability
 *   - Applied to all relevant servers (Coordinator and TabletServers)
 *   - Survive server restarts
 *
 * Usage examples:
 * {{{
 * -- Append a user to the SASL credentials map
 * CALL sys.append_cluster_configs(
 *   config_pairs => array('security.sasl.plain.credentials', 'bob:bob-secret'))
 *
 * -- Append multiple key-value pairs at once
 * CALL sys.append_cluster_configs(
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
 * `Successfully appended 1 configuration: security.sasl.plain.credentials=bob:bob-secret.`
 *
 * Note: APPEND operations are only supported for list-type or map-type configuration keys. The
 * server will reject the change if the configuration key is not a collection type. For map-type
 * configurations, values must use the `map-key:map-value` format. Appending a map entry whose key
 * already exists is rejected.
 */
class AppendClusterConfigsProcedure(tableCatalog: TableCatalog)
  extends CollectionClusterConfigsProcedure(tableCatalog) {

  override protected def opType: AlterConfigOpType = AlterConfigOpType.APPEND

  override protected def successVerb: String = "appended"

  override protected def failureVerb: String = "append"

  override def description(): String = {
    "Append values to collection-type cluster configurations dynamically."
  }
}

object AppendClusterConfigsProcedure {

  def builder(): ProcedureBuilder = {
    new BaseProcedure.Builder[AppendClusterConfigsProcedure]() {
      override protected def doBuild(): AppendClusterConfigsProcedure = {
        new AppendClusterConfigsProcedure(getTableCatalog)
      }
    }
  }
}
