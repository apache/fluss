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

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Routes unseen keys using the ranges from one statistics update. Each upstream task measures its
 * own traffic to each writer, including records with known keys. No unseen keys are retained.
 */
final class RangeRouting<K> {
    // Allow some skew for locality, but spill sustained traffic past a range boundary.
    private static final double LOAD_FACTOR = 1.25;
    // Scale the decay interval with parallelism so each writer sees a similar sample size.
    private static final int DECAY_RECORDS_PER_CHANNEL = 32;

    private final ShuffleKeyExtractor<K> extractor;
    private final List<K> orderedKeys;
    private final Map<K, PartitionAssignment> assignments;
    private final long[] sentWeights;

    private long totalWeight;
    private long recordsSinceDecay;
    private long neighborCounter;
    private int nextGlobal;

    RangeRouting(
            ShuffleKeyExtractor<K> extractor,
            List<K> orderedKeys,
            Map<K, PartitionAssignment> assignments,
            int channels) {
        this.extractor = extractor;
        this.orderedKeys = orderedKeys;
        this.assignments = assignments;
        this.sentWeights = new long[channels];
        this.nextGlobal = ThreadLocalRandom.current().nextInt(channels);
        this.neighborCounter = nextGlobal;
    }

    int selectUnknown(K key) {
        int index = Collections.binarySearch(orderedKeys, key, extractor.comparator());
        int insertionPoint = index < 0 ? -index - 1 : index;
        PartitionAssignment lower = neighbor(key, insertionPoint - 1);
        PartitionAssignment higher = neighbor(key, insertionPoint);
        double budget = LOAD_FACTOR * totalWeight / sentWeights.length;
        if (lower != null || higher != null) {
            // Ordered packing gives adjacent keys contiguous or overlapping writer intervals.
            int first = lower != null ? lower.firstSubtask() : higher.firstSubtask();
            int last = higher != null ? higher.lastSubtask() : lower.lastSubtask();
            int count = last - first + 1;
            for (int i = 0; i < count; i++) {
                int candidate = first + (int) Math.floorMod(neighborCounter++, (long) count);
                if (sentWeights[candidate] <= budget) {
                    return candidate;
                }
            }
        }

        // Keep this rotation independent of neighbor attempts to avoid skipping writers.
        for (int i = 0; i < sentWeights.length; i++) {
            int candidate = nextGlobal;
            nextGlobal = (nextGlobal + 1) % sentWeights.length;
            if (sentWeights[candidate] <= budget) {
                return candidate;
            }
        }
        // A budget above the mean always admits at least one writer.
        throw new IllegalStateException("No range shuffle writer within the load budget.");
    }

    @Nullable
    private PartitionAssignment neighbor(K key, int index) {
        if (index < 0 || index >= orderedKeys.size()) {
            return null;
        }
        K neighbor = orderedKeys.get(index);
        return extractor.samePartition(key, neighbor) ? assignments.get(neighbor) : null;
    }

    void record(int channel, long weight) {
        sentWeights[channel] += weight;
        totalWeight += weight;
        // Discount old traffic periodically, keeping the amortized work per record constant.
        if (++recordsSinceDecay >= (long) DECAY_RECORDS_PER_CHANNEL * sentWeights.length) {
            totalWeight = 0;
            for (int i = 0; i < sentWeights.length; i++) {
                sentWeights[i] /= 2;
                totalWeight += sentWeights[i];
            }
            recordsSinceDecay = 0;
        }
    }
}
