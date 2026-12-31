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

import org.apache.fluss.config.ConfigOptions
import org.apache.fluss.spark.FlussSparkTestBase

class SubtractClusterConfigsProcedureTest extends FlussSparkTestBase {

  private val credentialsKey = ConfigOptions.SERVER_SASL_CREDENTIALS.key()

  test("subtract_cluster_configs: append and then subtract a collection configuration") {
    try {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.append_cluster_configs(" +
          s"config_pairs => array('$credentialsKey', 'bob:bob-secret'))").collect()

      // Map subtract matches only the map key, so a different secret still removes "bob".
      val result = sql(
        s"CALL $DEFAULT_CATALOG.sys.subtract_cluster_configs(" +
          s"config_pairs => array('$credentialsKey', 'bob:any-secret'))").collect()

      assert(result.length == 1)
      assert(result.head.schema.fieldNames.sameElements(Array("result")))
      assert(
        result.head.getString(0) ==
          s"Successfully subtracted 1 configuration: $credentialsKey=bob:any-secret.")

      val getResult =
        sql(
          s"CALL $DEFAULT_CATALOG.sys.get_cluster_configs(config_keys => array('$credentialsKey'))")
          .collect()
      assert(getResult.length <= 1)
      if (getResult.length == 1 && getResult.head.getString(1) != null) {
        assert(!getResult.head.getString(1).contains("bob:"))
      }
    } finally {
      resetCredentials()
    }
  }

  test("subtract_cluster_configs: subtract multiple collection configuration pairs") {
    try {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.append_cluster_configs(" +
          s"config_pairs => array('$credentialsKey', 'bob:bob-secret', " +
          s"'$credentialsKey', 'alice:alice-secret'))").collect()

      val result = sql(
        s"CALL $DEFAULT_CATALOG.sys.subtract_cluster_configs(" +
          s"config_pairs => array('$credentialsKey', 'bob:bob-secret', " +
          s"'$credentialsKey', 'alice:alice-secret'))").collect()

      assert(result.length == 1)
      assert(result.head.schema.fieldNames.sameElements(Array("result")))
      assert(
        result.head.getString(0) ==
          s"Successfully subtracted 2 configurations: $credentialsKey=bob:bob-secret, " +
          s"$credentialsKey=alice:alice-secret.")
    } finally {
      resetCredentials()
    }
  }

  test("subtract_cluster_configs: missing map key is a no-op") {
    val result = sql(
      s"CALL $DEFAULT_CATALOG.sys.subtract_cluster_configs(" +
        s"config_pairs => array('$credentialsKey', 'nonexistent:whatever'))").collect()

    assert(result.length == 1)
    assert(
      result.head.getString(0) ==
        s"Successfully subtracted 1 configuration: $credentialsKey=nonexistent:whatever.")
  }

  test("subtract_cluster_configs: null element should fail") {
    val exception = intercept[RuntimeException] {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.subtract_cluster_configs(" +
          s"config_pairs => array('$credentialsKey', nullif('a', 'a')))").collect()
    }
    assert(exception.getMessage.contains("null element at position 1"))
  }

  test("subtract_cluster_configs: empty or blank key should fail") {
    val emptyKey = intercept[RuntimeException] {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.subtract_cluster_configs(" +
          "config_pairs => array('', 'bob:bob-secret'))").collect()
    }
    assert(emptyKey.getMessage.contains("Config key cannot be null or empty"))

    val blankKey = intercept[RuntimeException] {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.subtract_cluster_configs(" +
          "config_pairs => array('   ', 'bob:bob-secret'))").collect()
    }
    assert(blankKey.getMessage.contains("Config key cannot be null or empty"))
  }

  test("subtract_cluster_configs: empty config_pairs should fail") {
    val exception = intercept[RuntimeException] {
      sql(s"CALL $DEFAULT_CATALOG.sys.subtract_cluster_configs(config_pairs => array())").collect()
    }
    assert(exception.getMessage.contains("cannot be null or empty"))
  }

  test("subtract_cluster_configs: odd number of config_pairs should fail") {
    val exception = intercept[RuntimeException] {
      sql(s"CALL $DEFAULT_CATALOG.sys.subtract_cluster_configs(config_pairs => array('key1'))")
        .collect()
    }
    assert(exception.getMessage.contains("must be set in pairs"))
  }

  test("subtract_cluster_configs: non-collection key is rejected by the server") {
    val configKey = ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key()
    val exception = intercept[RuntimeException] {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.subtract_cluster_configs(" +
          s"config_pairs => array('$configKey', '200MB'))").collect()
    }
    assert(exception.getMessage.contains("Failed to subtract cluster config"))
    assert(
      exception.getMessage.contains(
        "APPEND/SUBTRACT operations are only supported for list-typed or map-typed config keys"))
  }

  private def resetCredentials(): Unit = {
    sql(s"CALL $DEFAULT_CATALOG.sys.reset_cluster_configs(config_keys => array('$credentialsKey'))")
      .collect()
  }
}
