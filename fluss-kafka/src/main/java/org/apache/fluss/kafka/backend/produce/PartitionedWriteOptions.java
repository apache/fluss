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

/** Limits for preparing partitioned Kafka inputs before any physical append. */
public final class PartitionedWriteOptions {

    public static final ConfigOption<Integer> PREPARATION_THREADS =
            ConfigBuilder.key("kafka.partitioned-write.preparation-threads")
                    .intType()
                    .defaultValue(2)
                    .withDescription("Workers for partition metadata lookup and Arrow encoding.");

    public static final ConfigOption<Integer> MAX_PENDING_INPUTS =
            ConfigBuilder.key("kafka.partitioned-write.max-pending-inputs")
                    .intType()
                    .defaultValue(64)
                    .withDescription("Maximum admitted Kafka TopicPartition inputs per server.");

    public static final ConfigOption<MemorySize> MAX_PENDING_BYTES =
            ConfigBuilder.key("kafka.partitioned-write.max-pending-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(256))
                    .withDescription("Budget for owned inputs and reserved encoded output bytes.");

    public static final ConfigOption<MemorySize> MAX_INPUT_BYTES =
            ConfigBuilder.key("kafka.partitioned-write.max-input-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(16))
                    .withDescription("Maximum input bytes, including estimated record overhead.");

    public static final ConfigOption<MemorySize> MAX_OUTPUT_BYTES =
            ConfigBuilder.key("kafka.partitioned-write.max-output-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(32))
                    .withDescription("Output budget reserved before accepting each input.");

    public static final ConfigOption<Integer> MAX_TARGETS =
            ConfigBuilder.key("kafka.partitioned-write.max-targets")
                    .intType()
                    .defaultValue(256)
                    .withDescription("Maximum physical buckets in one Kafka TopicPartition input.");

    public static final ConfigOption<MemorySize> MAX_DECODED_BYTES =
            ConfigBuilder.key("kafka.partitioned-write.max-decoded-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(64))
                    .withDescription("Reserved estimate for decoded rows, including schema width.");

    private PartitionedWriteOptions() {}
}
