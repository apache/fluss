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

package org.apache.fluss.kafka.backend.produce;

import org.apache.fluss.config.ConfigBuilder;
import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.MemorySize;

/** Limits for preparing and forwarding partitioned Kafka Produce requests. */
public final class PartitionedWriteOptions {

    /** Maximum number of destination buckets per Kafka partition batch. */
    public static final ConfigOption<Integer> MAX_TARGETS =
            ConfigBuilder.key("kafka.partitioned-write.max-targets")
                    .intType()
                    .defaultValue(256)
                    .withDescription("Maximum physical buckets in one Kafka TopicPartition input.");

    /** Maximum estimated decoded row size per Kafka partition batch. */
    public static final ConfigOption<MemorySize> MAX_DECODED_BYTES =
            ConfigBuilder.key("kafka.partitioned-write.max-decoded-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(64))
                    .withDescription(
                            "Maximum estimated bytes of decoded rows per Kafka partition batch.");

    /** Maximum combined WAL payload size per Kafka partition batch. */
    public static final ConfigOption<MemorySize> MAX_OUTPUT_BYTES =
            ConfigBuilder.key("kafka.partitioned-write.max-output-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(32))
                    .withDescription("Maximum encoded WAL bytes per Kafka partition batch.");

    /** Maximum forwarding RPCs in flight on one ingress server. */
    public static final ConfigOption<Integer> MAX_INFLIGHT_REQUESTS =
            ConfigBuilder.key("kafka.partitioned-write.max-inflight-requests")
                    .intType()
                    .defaultValue(128)
                    .withDescription("Maximum concurrent Kafka forwarding RPCs per TabletServer.");

    /** Maximum combined frame size of the forwarding RPCs in flight. */
    public static final ConfigOption<MemorySize> MAX_INFLIGHT_BYTES =
            ConfigBuilder.key("kafka.partitioned-write.max-inflight-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(128))
                    .withDescription(
                            "Maximum bytes in concurrent Kafka forwarding RPCs per TabletServer.");

    /** Maximum forwarding RPCs in flight from one ingress server to a single endpoint. */
    public static final ConfigOption<Integer> MAX_INFLIGHT_REQUESTS_PER_ENDPOINT =
            ConfigBuilder.key("kafka.partitioned-write.max-inflight-requests-per-endpoint")
                    .intType()
                    .defaultValue(16)
                    .withDescription("Maximum concurrent Kafka forwarding RPCs to one endpoint.");

    private PartitionedWriteOptions() {}
}
