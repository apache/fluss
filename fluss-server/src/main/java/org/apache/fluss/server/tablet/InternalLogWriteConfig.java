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

package org.apache.fluss.server.tablet;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.config.ConfigBuilder;
import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;

import java.time.Duration;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Admission and cleanup limits for Kafka forwarding through the shared RPC client. */
@Internal
public final class InternalLogWriteConfig {

    /** Maximum admitted requests, including requests waiting for control-thread dispatch. */
    public static final ConfigOption<Integer> MAX_REQUESTS =
            ConfigBuilder.key("kafka.forwarding.max-requests")
                    .intType()
                    .defaultValue(128)
                    .withDescription(
                            "Maximum admitted Kafka forwarding requests per TabletServer.");

    /** Maximum concurrently submitted requests per physical server endpoint. */
    public static final ConfigOption<Integer> MAX_REQUESTS_PER_ENDPOINT =
            ConfigBuilder.key("kafka.forwarding.max-requests-per-endpoint")
                    .intType()
                    .defaultValue(16)
                    .withDescription(
                            "Maximum Kafka forwarding requests sharing one endpoint connection.");

    /** Combined active request and conservatively retained network-byte budget. */
    public static final ConfigOption<MemorySize> MAX_BYTES =
            ConfigBuilder.key("kafka.forwarding.max-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.parse("128mb"))
                    .withDescription(
                            "Budget for active payload copies and request bytes whose physical network cleanup is unknown.");

    /** Maximum active bytes per endpoint, before a native connection accepts the request. */
    public static final ConfigOption<MemorySize> MAX_BYTES_PER_ENDPOINT =
            ConfigBuilder.key("kafka.forwarding.max-bytes-per-endpoint")
                    .memoryType()
                    .defaultValue(MemorySize.parse("64mb"))
                    .withDescription("Maximum admitted Kafka forwarding bytes per endpoint.");

    /** Network bytes retained conservatively after native requests fail. */
    public static final ConfigOption<MemorySize> MAX_UNCONFIRMED_NETWORK_BYTES =
            ConfigBuilder.key("kafka.forwarding.max-unconfirmed-network-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.parse("32mb"))
                    .withDescription(
                            "Maximum retained Kafka request bytes with unconfirmed network cleanup; reaching the limit rejects new forwarding.");

    /** How long to charge a failed request against the unconfirmed network-byte budget. */
    public static final ConfigOption<Duration> UNCONFIRMED_NETWORK_BYTES_TTL =
            ConfigBuilder.key("kafka.forwarding.unconfirmed-network-bytes-ttl")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(30))
                    .withDescription(
                            "Time to retain each failed Kafka forwarding request's estimated network bytes.");

    /** Maximum time the close caller waits for source payload cleanup. */
    public static final ConfigOption<Duration> CLOSE_TIMEOUT =
            ConfigBuilder.key("kafka.forwarding.close-timeout")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(5))
                    .withDescription(
                            "Maximum wait for admitted Kafka forwarding requests to release their source data on close.");

    final int maxRequests;
    final int maxRequestsPerEndpoint;
    final long maxBytes;
    final long maxBytesPerEndpoint;
    final long maxUnconfirmedNetworkBytes;
    final long unconfirmedNetworkBytesTtlMillis;
    final long closeTimeoutMillis;

    /** Reads and validates forwarding limits without modifying the supplied configuration. */
    public InternalLogWriteConfig(Configuration configuration) {
        maxRequests = configuration.get(MAX_REQUESTS);
        maxRequestsPerEndpoint = configuration.get(MAX_REQUESTS_PER_ENDPOINT);
        maxBytes = configuration.get(MAX_BYTES).getBytes();
        maxBytesPerEndpoint = configuration.get(MAX_BYTES_PER_ENDPOINT).getBytes();
        maxUnconfirmedNetworkBytes = configuration.get(MAX_UNCONFIRMED_NETWORK_BYTES).getBytes();
        unconfirmedNetworkBytesTtlMillis =
                configuration.get(UNCONFIRMED_NETWORK_BYTES_TTL).toMillis();
        closeTimeoutMillis = configuration.get(CLOSE_TIMEOUT).toMillis();
        checkArgument(
                maxRequests > 0 && maxRequestsPerEndpoint > 0,
                "Forwarding request limits must be positive.");
        checkArgument(
                maxBytes > 0 && maxBytesPerEndpoint > 0,
                "Forwarding byte limits must be positive.");
        checkArgument(
                maxUnconfirmedNetworkBytes > 0, "Unconfirmed network-byte limit must be positive.");
        checkArgument(
                unconfirmedNetworkBytesTtlMillis > 0,
                "Unconfirmed network-byte TTL must be at least one millisecond.");
        checkArgument(closeTimeoutMillis > 0, "Forwarding close timeout must be positive.");
    }
}
