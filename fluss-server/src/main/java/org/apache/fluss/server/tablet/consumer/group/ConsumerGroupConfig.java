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

package org.apache.fluss.server.tablet.consumer.group;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Validated coordinator settings, with wire durations expressed in milliseconds. */
final class ConsumerGroupConfig {
    final long sessionTimeoutMs;
    final int heartbeatIntervalMs;
    final int minRebalanceTimeoutMs;
    final int maxRebalanceTimeoutMs;
    final int maxSize;
    final long retentionMs;
    final long renewalIntervalMs;

    ConsumerGroupConfig(Configuration conf) {
        sessionTimeoutMs = conf.get(ConfigOptions.CONSUMER_GROUP_SESSION_TIMEOUT).toMillis();
        heartbeatIntervalMs =
                Math.toIntExact(
                        conf.get(ConfigOptions.CONSUMER_GROUP_HEARTBEAT_INTERVAL).toMillis());
        minRebalanceTimeoutMs =
                Math.toIntExact(
                        conf.get(ConfigOptions.CONSUMER_GROUP_MIN_REBALANCE_TIMEOUT).toMillis());
        maxRebalanceTimeoutMs =
                Math.toIntExact(
                        conf.get(ConfigOptions.CONSUMER_GROUP_MAX_REBALANCE_TIMEOUT).toMillis());
        maxSize = conf.getInt(ConfigOptions.CONSUMER_GROUP_MAX_SIZE);
        retentionMs = conf.get(ConfigOptions.OFFSETS_RETENTION).toMillis();
        renewalIntervalMs = retentionMs > 0 ? Math.max(1, retentionMs / 2) : Long.MAX_VALUE;
        checkArgument(
                heartbeatIntervalMs > 0 && heartbeatIntervalMs < sessionTimeoutMs,
                "Consumer group heartbeat interval must be positive and shorter than the session timeout.");
        checkArgument(
                minRebalanceTimeoutMs > 0 && minRebalanceTimeoutMs <= maxRebalanceTimeoutMs,
                "Minimum rebalance timeout must be positive and cannot exceed the maximum.");
        checkArgument(maxSize > 0, "Consumer group max size must be positive.");
    }

    int clampTimeout(int timeoutMs) {
        return Math.max(minRebalanceTimeoutMs, Math.min(maxRebalanceTimeoutMs, timeoutMs));
    }
}
