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

package org.apache.fluss.server.kv.rocksdb;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.config.cluster.AlterConfig;
import org.apache.fluss.config.cluster.AlterConfigOpType;
import org.apache.fluss.exception.ConfigException;

import java.util.List;

/** Stateless validation of explicit dynamic managed-memory overrides. */
public final class ManagedMemoryConfigValidator {
    private ManagedMemoryConfigValidator() {}

    /**
     * Validates each SET before applying or persisting the batch. DELETE restores each server's
     * startup value, which may be zero for a server with managed memory disabled.
     */
    public static void validateOverrides(List<AlterConfig> changes) {
        for (AlterConfig change : changes) {
            if (change.opType() == AlterConfigOpType.SET) {
                validateManagedMemoryOverride(change.key(), change.value());
            }
        }
    }

    private static void validateManagedMemoryOverride(String key, String value) {
        try {
            if (key.equals(ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_SIZE.key())
                    || key.equals(
                            ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA.key())) {
                if (value == null || MemorySize.parse(value).getBytes() <= 0) {
                    throw new ConfigException(key + " must be positive when set dynamically.");
                }
            } else if (key.equals(
                    ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_WRITE_BUFFER_FLUSH_THRESHOLD_RATIO
                            .key())) {
                double ratio = value == null ? Double.NaN : Double.parseDouble(value);
                if (!(ratio > 0 && ratio <= 1)) {
                    throw new ConfigException(key + " must be finite and in (0, 1].");
                }
            }
        } catch (IllegalArgumentException e) {
            throw new ConfigException("Invalid managed RocksDB memory override for " + key, e);
        }
    }
}
