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

class AppendClusterConfigsProcedureTest extends FlussSparkTestBase {

  private val credentialsKey = ConfigOptions.SERVER_SASL_CREDENTIALS.key()

  test("append_cluster_configs: append a single collection configuration") {
    val configValue = "bob:bob-secret"
    try {
      val result = sql(
        s"CALL $DEFAULT_CATALOG.sys.append_cluster_configs(" +
          s"config_pairs => array('$credentialsKey', '$configValue'))").collect()

      assert(result.length == 1)
      assert(result.head.schema.fieldNames.sameElements(Array("result")))
      assert(
        result.head.getString(0) ==
          s"Successfully appended 1 configuration: $credentialsKey=$configValue.")

      val getResult =
        sql(
          s"CALL $DEFAULT_CATALOG.sys.get_cluster_configs(config_keys => array('$credentialsKey'))")
          .collect()
      assert(getResult.length == 1)
      assert(getResult.head.getString(0) == credentialsKey)
      // Passwords are redacted when configs are read back.
      assert(getResult.head.getString(1).contains("bob:******"))
      assert(getResult.head.getString(2) == "DYNAMIC")
    } finally {
      resetCredentials()
    }
  }

  test("append_cluster_configs: append multiple collection configuration pairs") {
    try {
      val result = sql(
        s"CALL $DEFAULT_CATALOG.sys.append_cluster_configs(" +
          s"config_pairs => array('$credentialsKey', 'bob:bob-secret', " +
          s"'$credentialsKey', 'alice:alice-secret'))").collect()

      assert(result.length == 1)
      assert(result.head.schema.fieldNames.sameElements(Array("result")))
      assert(
        result.head.getString(0) ==
          s"Successfully appended 2 configurations: $credentialsKey=bob:bob-secret, " +
          s"$credentialsKey=alice:alice-secret.")

      val getResult =
        sql(
          s"CALL $DEFAULT_CATALOG.sys.get_cluster_configs(config_keys => array('$credentialsKey'))")
          .collect()
      assert(getResult.length == 1)
      assert(getResult.head.getString(1).contains("bob:******"))
      assert(getResult.head.getString(1).contains("alice:******"))
    } finally {
      resetCredentials()
    }
  }

  test("append_cluster_configs: null element should fail") {
    val nullValue = intercept[RuntimeException] {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.append_cluster_configs(" +
          s"config_pairs => array('$credentialsKey', nullif('a', 'a')))").collect()
    }
    assert(nullValue.getMessage.contains("null element at position 1"))

    val nullKey = intercept[RuntimeException] {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.append_cluster_configs(" +
          s"config_pairs => array(nullif('a', 'a'), 'bob:bob-secret'))").collect()
    }
    assert(nullKey.getMessage.contains("null element at position 0"))
  }

  test("append_cluster_configs: empty or blank key should fail") {
    val emptyKey = intercept[RuntimeException] {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.append_cluster_configs(" +
          "config_pairs => array('', 'bob:bob-secret'))").collect()
    }
    assert(emptyKey.getMessage.contains("Config key cannot be null or empty"))

    val blankKey = intercept[RuntimeException] {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.append_cluster_configs(" +
          "config_pairs => array('   ', 'bob:bob-secret'))").collect()
    }
    assert(blankKey.getMessage.contains("Config key cannot be null or empty"))
  }

  test("append_cluster_configs: key is trimmed") {
    val configValue = "bob:bob-secret"
    try {
      val trimmed = sql(
        s"CALL $DEFAULT_CATALOG.sys.append_cluster_configs(" +
          s"config_pairs => array('  $credentialsKey  ', '$configValue'))").collect()

      assert(trimmed.length == 1)
      assert(
        trimmed.head.getString(0) ==
          s"Successfully appended 1 configuration: $credentialsKey=$configValue.")
    } finally {
      resetCredentials()
    }
  }

  test("append_cluster_configs: empty config_pairs should fail") {
    val exception = intercept[RuntimeException] {
      sql(s"CALL $DEFAULT_CATALOG.sys.append_cluster_configs(config_pairs => array())").collect()
    }
    assert(exception.getMessage.contains("cannot be null or empty"))
  }

  test("append_cluster_configs: odd number of config_pairs should fail") {
    val exception = intercept[RuntimeException] {
      sql(s"CALL $DEFAULT_CATALOG.sys.append_cluster_configs(config_pairs => array('key1'))")
        .collect()
    }
    assert(exception.getMessage.contains("must be set in pairs"))
  }

  test("append_cluster_configs: non-collection key is rejected by the server") {
    val configKey = ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key()
    val exception = intercept[RuntimeException] {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.append_cluster_configs(" +
          s"config_pairs => array('$configKey', '200MB'))").collect()
    }
    assert(exception.getMessage.contains("Failed to append cluster config"))
    assert(
      exception.getMessage.contains(
        "APPEND/SUBTRACT operations are only supported for list-typed or map-typed config keys"))
  }

  private def resetCredentials(): Unit = {
    sql(s"CALL $DEFAULT_CATALOG.sys.reset_cluster_configs(config_keys => array('$credentialsKey'))")
      .collect()
  }
}
