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

package org.apache.fluss.flink.sink.shuffle;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.bucketing.BucketingFunction;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.flink.row.RowWithOp;
import org.apache.fluss.flink.sink.ChannelComputer;
import org.apache.fluss.flink.sink.serializer.FlussSerializationSchema;
import org.apache.fluss.flink.sink.serializer.SerializerInitContextImpl;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.types.RowType;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Distributes records using the most recent global key weights.
 *
 * @param <InputT> input record type
 * @param <K> shuffle key type
 */
@Internal
public class StatisticsOrRecordChannelComputer<InputT, K>
        implements ChannelComputer<StatisticsOrRecord<InputT, K>> {
    private static final Logger LOG =
            LoggerFactory.getLogger(StatisticsOrRecordChannelComputer.class);

    private final @Nullable DataLakeFormat lakeFormat;
    private final RowType flussRowType;
    private final List<String> bucketKeys;
    private final ShuffleKeyExtractor<K> keyExtractor;
    private final FlussSerializationSchema<InputT> serializationSchema;
    private final int bucketNum;

    private transient int downstreamNumChannels;
    private transient KeyEncoder bucketKeyEncoder;
    private transient Map<K, PartitionAssignment> assignments;
    @Nullable private transient RangeRouting<K> rangeRouting;
    private transient int nextChannel;
    private transient BucketingFunction bucketingFunction;
    private transient Random random;

    /** Creates a partition or range shuffle using the supplied key extractor. */
    public StatisticsOrRecordChannelComputer(
            RowType flussRowType,
            List<String> bucketKeys,
            ShuffleKeyExtractor<K> keyExtractor,
            int bucketNum,
            @Nullable DataLakeFormat lakeFormat,
            FlussSerializationSchema<InputT> serializationSchema) {
        checkArgument(keyExtractor != null, "Shuffle key extractor cannot be null.");
        this.flussRowType = flussRowType;
        this.bucketKeys = bucketKeys;
        this.keyExtractor = keyExtractor;
        this.bucketNum = bucketNum;
        this.lakeFormat = lakeFormat;
        this.serializationSchema = serializationSchema;
    }

    @Override
    public void setup(int numChannels) {
        LOG.info("Setting up with {} downstream channels", numChannels);
        this.downstreamNumChannels = numChannels;
        this.assignments = new HashMap<>();
        this.rangeRouting = null;
        this.random = ThreadLocalRandom.current();
        // Avoid synchronizing the first writer across upstream subtasks.
        this.nextChannel = random.nextInt(numChannels);
        if (useBucketAssignment()) {
            this.bucketingFunction = BucketingFunction.of(lakeFormat);
            this.bucketKeyEncoder =
                    KeyEncoder.ofBucketKeyEncoder(flussRowType, bucketKeys, lakeFormat);
        }
        try {
            this.serializationSchema.open(
                    new SerializerInitContextImpl(flussRowType, keyExtractor.isRange()));
        } catch (Exception e) {
            throw new FlussRuntimeException(e);
        }
    }

    @Override
    public int channel(StatisticsOrRecord<InputT, K> wrapper) {
        if (wrapper.isStatistics()) {
            updateAssignments(wrapper.statistics().result());
            return roundRobin();
        }
        if (keyExtractor.isRange() && rangeRouting == null) {
            // There are no ranges before the first report or after a restart.
            return roundRobin();
        }

        RowWithOp row;
        try {
            row = serializationSchema.serialize(wrapper.record());
        } catch (Exception e) {
            throw new FlussRuntimeException("Failed to serialize record for dynamic shuffle", e);
        }
        K key = keyExtractor.getKey(row.getRow());
        PartitionAssignment assignment = assignments.get(key);
        if (rangeRouting != null) {
            int channel =
                    assignment == null
                            ? rangeRouting.selectUnknown(key)
                            : assignment.select(row.getRow());
            rangeRouting.record(channel, StatisticsUtil.recordWeight(row));
            return channel;
        }

        if (assignment == null) {
            assignment = newPartitionAssignment(key);
            assignments.put(key, assignment);
        }
        return assignment.select(row.getRow());
    }

    private int roundRobin() {
        int channel = nextChannel;
        nextChannel = (nextChannel + 1) % downstreamNumChannels;
        return channel;
    }

    private boolean useBucketAssignment() {
        return !keyExtractor.isRange() && bucketKeys != null && !bucketKeys.isEmpty();
    }

    private void updateAssignments(Map<K, Long> weights) {
        assignments = new HashMap<>(weights.size());
        rangeRouting = null;
        if (weights.isEmpty()) {
            return;
        }

        if (keyExtractor.isRange()) {
            // Sort once for both weighted packing and binary search on unseen keys.
            List<K> orderedKeys = new ArrayList<>(weights.keySet());
            orderedKeys.sort(keyExtractor.comparator());
            assignWriters(orderedKeys, weights);
            rangeRouting =
                    new RangeRouting<>(
                            keyExtractor, orderedKeys, assignments, downstreamNumChannels);
        } else {
            assignWriters(weights.keySet(), weights);
        }
    }

    /** Fill one writer at a time, splitting keys that cross a writer's target weight. */
    private void assignWriters(Iterable<K> keys, Map<K, Long> weights) {
        long totalWeight = weights.values().stream().mapToLong(Long::longValue).sum();
        long target = (totalWeight - 1) / downstreamNumChannels + 1;
        int writer = 0;
        long available = target;
        for (K key : keys) {
            long remaining = weights.get(key);
            checkArgument(remaining > 0, "Shuffle weights must be positive.");
            List<Integer> subtasks = new ArrayList<>(1);
            List<Long> shares = new ArrayList<>(1);
            while (remaining > 0) {
                checkState(
                        writer < downstreamNumChannels,
                        "Exhausted writers during shuffle assignment.");
                long share = Math.min(remaining, available);
                subtasks.add(writer);
                shares.add(share);
                remaining -= share;
                available -= share;
                if (available == 0) {
                    writer++;
                    available = target;
                }
            }
            assignments.put(key, createAssignment(subtasks, shares));
        }
    }

    private PartitionAssignment newPartitionAssignment(K key) {
        int count = Math.min(bucketNum, downstreamNumChannels);
        int start = Math.abs(key.hashCode() % downstreamNumChannels);
        List<Integer> subtasks = new ArrayList<>(count);
        List<Long> shares = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            subtasks.add((start + i) % downstreamNumChannels);
            shares.add(1L);
        }
        return createAssignment(subtasks, shares);
    }

    private PartitionAssignment createAssignment(List<Integer> subtasks, List<Long> shares) {
        return useBucketAssignment()
                ? new WeightedBucketIdAssignment(
                        subtasks, shares, bucketNum, bucketKeyEncoder, bucketingFunction, random)
                : new WeightedRandomAssignment(subtasks, shares, random);
    }

    @Override
    public String toString() {
        return keyExtractor.isRange() ? "ADAPTIVE_RANGE" : "PARTITION_DYNAMIC";
    }

    @VisibleForTesting
    Map<K, PartitionAssignment> getAssignments() {
        return assignments;
    }

    @VisibleForTesting
    void setRandom(Random random) {
        this.random = random;
    }
}
