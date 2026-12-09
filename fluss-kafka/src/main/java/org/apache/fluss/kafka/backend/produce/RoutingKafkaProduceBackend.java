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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TopicWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.TopicResult;
import org.apache.fluss.kafka.mapping.KafkaTopicMapper;
import org.apache.fluss.server.metadata.MetadataView;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.tablet.TabletService;
import org.apache.fluss.utils.IOUtils;

import org.apache.kafka.common.errors.InvalidTopicException;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** Dispatches topic writes by table type while preserving multi-table appends and result order. */
@Internal
public final class RoutingKafkaProduceBackend implements KafkaProduceBackend {
    private final TabletServerMetadataCache metadata;
    private final KafkaTopicMapper topicMapper;
    private final KafkaProduceBackend direct;
    private final KafkaProduceBackend partitioned;

    /** Creates the two write backends for this TabletServer. */
    public RoutingKafkaProduceBackend(
            TabletService service, KafkaTopicMapper topicMapper, Configuration conf) {
        this.metadata = service.getMetadataCache();
        this.topicMapper = topicMapper;
        this.direct = new GatewayKafkaProduceBackend(service, topicMapper);
        this.partitioned = new PartitionedKafkaProduceBackend(service, topicMapper, conf);
    }

    @Override
    public CompletableFuture<KafkaProduceResult> write(KafkaProduceCommand command) {
        long deadlineNanos = command.deadlineNanos();
        MetadataView view = metadata.getMetadataView(command.listenerName(), ignored -> true);
        List<TopicWrite> directTopics = new ArrayList<>();
        List<TopicWrite> partitionedTopics = new ArrayList<>();
        BitSet partitionedPositions = new BitSet();
        for (int i = 0; i < command.topics().size(); i++) {
            TopicWrite topic = command.topics().get(i);
            MetadataView.Table table = partitionedTable(view, topic.topicName());
            if (table != null) {
                partitionedPositions.set(i);
                partitionedTopics.add(new TopicWrite(topic, table));
            } else {
                directTopics.add(topic);
            }
        }
        if (partitionedTopics.isEmpty()) {
            return direct.write(command);
        }
        CompletableFuture<KafkaProduceResult> forwarded =
                partitioned.write(command.withTopics(partitionedTopics, deadlineNanos));
        if (directTopics.isEmpty()) {
            return forwarded;
        }

        return forwarded.thenCombine(
                direct.write(command.withTopics(directTopics, deadlineNanos)),
                (forwardedResult, directResult) -> {
                    Iterator<TopicResult> forwardedTopics = forwardedResult.topics().iterator();
                    Iterator<TopicResult> localTopics = directResult.topics().iterator();
                    List<TopicResult> topics = new ArrayList<>();
                    while (forwardedTopics.hasNext() || localTopics.hasNext()) {
                        topics.add(
                                partitionedPositions.get(topics.size())
                                        ? forwardedTopics.next()
                                        : localTopics.next());
                    }
                    return new KafkaProduceResult(topics);
                });
    }

    @Nullable
    private MetadataView.Table partitionedTable(MetadataView view, String topicName) {
        try {
            return view.getTable(topicMapper.toTablePath(topicName))
                    .filter(MetadataView.Table::isPartitioned)
                    .orElse(null);
        } catch (InvalidTopicException invalid) {
            // Let the direct backend report the lookup error for this topic's partitions.
            return null;
        }
    }

    @Override
    public void close() throws Exception {
        IOUtils.closeAll(partitioned, direct);
    }
}
