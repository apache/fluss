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

package org.apache.fluss.kafka.transcode;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.kafka.format.KafkaFieldDecoder;
import org.apache.fluss.kafka.format.KafkaFormatFactoryRegistry;
import org.apache.fluss.metadata.KafkaTableSchema;

import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Immutable conversion plan shared across requests without retaining records or Arrow resources.
 */
@Internal
@ThreadSafe
final class KafkaTopicWritePlan {
    private final KafkaRowAssembler rowAssembler;
    private final int ingressPartitions;

    KafkaTopicWritePlan(KafkaTableSchema topicSchema, KafkaFormatFactoryRegistry formats) {
        KafkaFieldDecoder valueDecoder = formats.createDecoder(checkNotNull(topicSchema));
        this.ingressPartitions = topicSchema.ingressPartitions();
        List<KafkaPartitionExtractor> extractors = new ArrayList<>();
        topicSchema
                .partitionMappings()
                .forEach(
                        (column, expression) -> {
                            int position = topicSchema.rowType().getFieldIndex(column);
                            extractors.add(
                                    new KafkaPartitionExtractor(
                                            column,
                                            position,
                                            expression,
                                            topicSchema.rowType().getTypeAt(position)));
                        });
        this.rowAssembler = new KafkaRowAssembler(topicSchema, valueDecoder, extractors);
    }

    int ingressPartitions() {
        return ingressPartitions;
    }

    KafkaRowAssembler rowAssembler() {
        return rowAssembler;
    }
}
