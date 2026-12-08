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
import org.apache.fluss.metadata.TableInfo;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Immutable cache of selected table properties, published with the routing snapshot.
 *
 * <p>Kafka metadata lookups use the routing properties. Partitioned Kafka writes also need the
 * table descriptor to encode records.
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

    /** Kafka write and routing metadata published atomically with table routing. */
    static final class KafkaProperties {
        final boolean enabled;
        final int partitionedBucketCount;
        @Nullable final TableInfo partitionedTableInfo;

        private KafkaProperties(boolean enabled, TableInfo table) {
            this.enabled = enabled;
            this.partitionedBucketCount = table.isPartitioned() ? table.getNumBuckets() : 0;
            this.partitionedTableInfo = enabled && table.isPartitioned() ? table : null;
        }
    }

    /** Accumulates updates before publishing properties together with routing metadata. */
    static final class Builder {
        private final Map<Long, KafkaProperties> propertiesByTableId;

        private Builder(ServerTablePropertyCache cache) {
            propertiesByTableId = new HashMap<>(cache.propertiesByTableId);
        }

        void update(TableInfo table) {
            boolean enabled;
            try {
                enabled = table.getProperties().get(ConfigOptions.TABLE_KAFKA_ENABLED);
            } catch (IllegalArgumentException e) {
                // Historical malformed flags must not prevent publishing the metadata snapshot.
                enabled = false;
            }
            propertiesByTableId.put(table.getTableId(), new KafkaProperties(enabled, table));
        }

        void remove(long tableId) {
            propertiesByTableId.remove(tableId);
        }

        ServerTablePropertyCache build() {
            return new ServerTablePropertyCache(new HashMap<>(propertiesByTableId));
        }
    }
}
