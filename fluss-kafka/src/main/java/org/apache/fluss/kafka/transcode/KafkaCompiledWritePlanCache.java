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
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TableInfo;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Supplier;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Bounded cache of Kafka write plans. Conversion properties can change without a new schema ID. */
@Internal
@ThreadSafe
final class KafkaCompiledWritePlanCache {

    static final long DEFAULT_MAXIMUM_SIZE = 1_000L;
    private static final Duration EXPIRE_AFTER_ACCESS = Duration.ofMinutes(5);

    private final Cache<List<?>, KafkaTopicWritePlan> plans;

    /** Creates a bounded write plan cache with the default capacity. */
    KafkaCompiledWritePlanCache() {
        this(DEFAULT_MAXIMUM_SIZE);
    }

    @VisibleForTesting
    KafkaCompiledWritePlanCache(long maximumSize) {
        this(maximumSize, Ticker.systemTicker());
    }

    @VisibleForTesting
    KafkaCompiledWritePlanCache(long maximumSize, Ticker ticker) {
        checkArgument(
                maximumSize > 0, "Kafka compiled write plan cache size must be greater than zero.");
        this.plans =
                Caffeine.newBuilder()
                        .maximumSize(maximumSize)
                        .expireAfterAccess(EXPIRE_AFTER_ACCESS)
                        .ticker(ticker)
                        .build();
    }

    /**
     * Returns the plan for the current schema and conversion properties, compiling it on demand.
     */
    public KafkaTopicWritePlan getOrCompile(
            TableInfo tableInfo, Supplier<KafkaTopicWritePlan> planCompiler) {
        checkNotNull(planCompiler);
        return plans.get(key(tableInfo), ignored -> checkNotNull(planCompiler.get()));
    }

    /** Invalidates the cached plan for this schema and its conversion properties. */
    public void invalidate(TableInfo tableInfo) {
        plans.invalidate(key(tableInfo));
    }

    /** Returns the matching plan, or {@code null} when the cache has no entry. */
    @Nullable
    KafkaTopicWritePlan getIfPresent(TableInfo tableInfo) {
        return plans.getIfPresent(key(tableInfo));
    }

    @VisibleForTesting
    long estimatedSize() {
        plans.cleanUp();
        return plans.estimatedSize();
    }

    private static List<?> key(TableInfo tableInfo) {
        Configuration properties = tableInfo.getProperties();
        List<Object> mappings = new ArrayList<>(tableInfo.getPartitionKeys().size());
        for (String column : tableInfo.getPartitionKeys()) {
            mappings.add(
                    properties
                            .getRawValue(
                                    ConfigOptions.TABLE_KAFKA_PARTITION_PREFIX
                                            + column
                                            + ConfigOptions.TABLE_KAFKA_PARTITION_VALUE_SUFFIX)
                            .orElse(null));
        }
        return Arrays.asList(
                tableInfo.getTableId(),
                tableInfo.getSchemaId(),
                properties.getValue(ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_TYPE),
                properties.getValue(ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_LAYOUT),
                mappings,
                properties.getOptional(ConfigOptions.TABLE_AUTO_PARTITION_TIMEZONE).orElse("UTC"),
                tableInfo.getNumBuckets());
    }
}
