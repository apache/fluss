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

package org.apache.fluss.server.metadata;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TableInfo;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Immutable cache of selected table properties, published with the routing snapshot.
 *
 * <p>Only Kafka enablement and logical routing primitives are retained, never property maps,
 * descriptors or schemas. Reads never access ZK.
 */
@ThreadSafe
final class ServerTablePropertyCache {
    private final Map<Long, KafkaProperties> propertiesByTableId;

    private ServerTablePropertyCache(Map<Long, KafkaProperties> propertiesByTableId) {
        this.propertiesByTableId = Collections.unmodifiableMap(propertiesByTableId);
    }

    static ServerTablePropertyCache empty() {
        return new ServerTablePropertyCache(Collections.emptyMap());
    }

    @Nullable
    KafkaProperties getKafkaProperties(long tableId) {
        return propertiesByTableId.get(tableId);
    }

    Builder toBuilder() {
        return new Builder(this);
    }

    /** Primitive Kafka routing properties published atomically with table routing. */
    static final class KafkaProperties {
        final boolean enabled;
        final boolean partitioned;
        final int ingressPartitions;

        private KafkaProperties(boolean enabled, boolean partitioned, int ingressPartitions) {
            this.enabled = enabled;
            this.partitioned = partitioned;
            this.ingressPartitions = ingressPartitions;
        }
    }

    /** Accumulates updates before publishing properties together with routing metadata. */
    static final class Builder {
        private final Map<Long, KafkaProperties> propertiesByTableId;

        private Builder(ServerTablePropertyCache cache) {
            propertiesByTableId = new HashMap<>(cache.propertiesByTableId);
        }

        void update(TableInfo table) {
            Configuration properties = table.getProperties();
            boolean partitioned = table.isPartitioned();
            // DDL validates these properties. Historical invalid values must not enable Kafka or
            // prevent the remaining cluster metadata from being applied.
            KafkaProperties kafkaProperties;
            try {
                boolean enabled = properties.get(ConfigOptions.TABLE_KAFKA_ENABLED);
                int ingressPartitions =
                        partitioned
                                ? properties.getInt(
                                        ConfigOptions.TABLE_KAFKA_INGRESS_PARTITIONS,
                                        table.getNumBuckets())
                                : 0;
                boolean valid =
                        partitioned
                                ? ingressPartitions > 0
                                : !properties.contains(
                                        ConfigOptions.TABLE_KAFKA_INGRESS_PARTITIONS);
                kafkaProperties =
                        new KafkaProperties(enabled && valid, partitioned, ingressPartitions);
            } catch (IllegalArgumentException e) {
                kafkaProperties = new KafkaProperties(false, partitioned, 0);
            }
            propertiesByTableId.put(table.getTableId(), kafkaProperties);
        }

        void remove(long tableId) {
            propertiesByTableId.remove(tableId);
        }

        ServerTablePropertyCache build() {
            return new ServerTablePropertyCache(new HashMap<>(propertiesByTableId));
        }
    }
}
