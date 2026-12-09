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

class SetClusterConfigsProcedureTest extends FlussSparkTestBase {

  test("set_cluster_configs: set a single configuration") {
    val configKey = ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key()
    val configValue = "200MB"

    val result = sql(
      s"CALL $DEFAULT_CATALOG.sys.set_cluster_configs(config_pairs => array('$configKey', '$configValue'))")
      .collect()

    assert(result.length == 1)
    assert(result.head.getString(0) == configKey)
    assert(result.head.getString(1) == configValue)
    assert(result.head.getString(2).contains("Successfully"))

    // Verify the configuration was actually set
    val getResult =
      sql(s"CALL $DEFAULT_CATALOG.sys.get_cluster_configs(config_keys => array('$configKey'))")
        .collect()

    assert(getResult.length == 1)
    assert(getResult.head.getString(0) == configKey)
    assert(getResult.head.getString(1) == configValue)
    assert(getResult.head.getString(2) == "DYNAMIC")
  }

  test("set_cluster_configs: set multiple configurations") {
    val key1 = ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key()
    val value1 = "100MB"
    val key2 = ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER.key()
    val value2 = "2"

    val result = sql(
      s"CALL $DEFAULT_CATALOG.sys.set_cluster_configs(config_pairs => array('$key1', '$value1', '$key2', '$value2'))")
      .collect()

    assert(result.length == 2)
    assert(
      result.head.schema.fieldNames.sameElements(Array("config_key", "config_value", "result")))
    assert(result(0).getString(0) == key1)
    assert(result(0).getString(1) == value1)
    assert(result(0).getString(2) == s"Successfully set configuration '$key1' to '$value1'.")
    assert(result(1).getString(0) == key2)
    assert(result(1).getString(1) == value2)
    assert(result(1).getString(2) == s"Successfully set configuration '$key2' to '$value2'.")
  }

  test("set_cluster_configs: null element should fail") {
    val configKey = ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key()
    // CALL has no NULL literal. nullif builds a null array element the procedure can reject.
    val nullValue = intercept[RuntimeException] {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.set_cluster_configs(" +
          s"config_pairs => array('$configKey', nullif('a', 'a')))").collect()
    }
    assert(nullValue.getMessage.contains("null element at position 1"))

    val nullKey = intercept[RuntimeException] {
      sql(
        s"CALL $DEFAULT_CATALOG.sys.set_cluster_configs(" +
          s"config_pairs => array(nullif('a', 'a'), '100MB'))").collect()
    }
    assert(nullKey.getMessage.contains("null element at position 0"))
  }

  test("set_cluster_configs: empty or blank key should fail") {
    val emptyKey = intercept[RuntimeException] {
      sql(s"CALL $DEFAULT_CATALOG.sys.set_cluster_configs(config_pairs => array('', '100MB'))")
        .collect()
    }
    assert(emptyKey.getMessage.contains("Config key cannot be null or empty"))

    val blankKey = intercept[RuntimeException] {
      sql(s"CALL $DEFAULT_CATALOG.sys.set_cluster_configs(config_pairs => array('   ', '100MB'))")
        .collect()
    }
    assert(blankKey.getMessage.contains("Config key cannot be null or empty"))
  }

  test("set_cluster_configs: key is trimmed and empty value is left to the server") {
    val configKey = ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key()
    val configValue = "120MB"
    val trimmed = sql(
      s"CALL $DEFAULT_CATALOG.sys.set_cluster_configs(" +
        s"config_pairs => array('  $configKey  ', '$configValue'))").collect()

    assert(trimmed.length == 1)
    assert(trimmed.head.getString(0) == configKey)
    assert(trimmed.head.getString(1) == configValue)
    assert(
      trimmed.head.getString(
        2) == s"Successfully set configuration '$configKey' to '$configValue'.")

    val emptyValue = intercept[RuntimeException] {
      sql(s"CALL $DEFAULT_CATALOG.sys.set_cluster_configs(config_pairs => array('$configKey', ''))")
        .collect()
    }
    assert(!emptyValue.getMessage.contains("Config key cannot be null or empty"))
    assert(emptyValue.getMessage.contains("Failed to set cluster config"))
  }

  test("set_cluster_configs: empty config_pairs should fail") {
    val exception = intercept[RuntimeException] {
      sql(s"CALL $DEFAULT_CATALOG.sys.set_cluster_configs(config_pairs => array())").collect()
    }
    assert(exception.getMessage.contains("cannot be null or empty"))
  }

  test("set_cluster_configs: odd number of config_pairs should fail") {
    val exception = intercept[RuntimeException] {
      sql(s"CALL $DEFAULT_CATALOG.sys.set_cluster_configs(config_pairs => array('key1'))").collect()
    }
    assert(exception.getMessage.contains("must be set in pairs"))
  }
}
