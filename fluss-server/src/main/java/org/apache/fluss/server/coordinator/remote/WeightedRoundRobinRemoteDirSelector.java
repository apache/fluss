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

package org.apache.fluss.server.coordinator.remote;

import org.apache.fluss.exception.ConfigException;

import java.util.Collections;
import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Weighted Round-robin remote data dir selector using Interleaved (Smooth) Weighted Round-Robin
 * algorithm.
 *
 * <p>This implementation uses the smooth weighted round-robin algorithm (also known as interleaved
 * weighted round-robin), which distributes selections more evenly compared to traditional weighted
 * round-robin. Instead of selecting the same node consecutively based on its weight, it interleaves
 * selections to achieve a smoother distribution.
 *
 * <p>Algorithm:
 *
 * <ol>
 *   <li>Each node maintains a currentWeight initialized to 0
 *   <li>On each selection: add the node's configured weight to its currentWeight
 *   <li>Select the node with the highest currentWeight
 *   <li>Subtract the total weight sum from the selected node's currentWeight
 * </ol>
 *
 * <p>Example: For nodes A, B, C with weights 5, 1, 1 (total=7), the selection sequence would be: A,
 * A, B, A, C, A, A (instead of A, A, A, A, A, B, C in traditional WRR).
 */
public class WeightedRoundRobinRemoteDirSelector implements RemoteDirSelector {

    private final String remoteDataDir;
    private final List<String> remoteDataDirs;
    private final int[] weights;
    private final long totalWeight;

    // A score can exceed Integer.MAX_VALUE even when the total weight fits in an int.
    private final long[] currentWeights;

    // Lock object for thread safety
    private final Object lock = new Object();

    public WeightedRoundRobinRemoteDirSelector(
            String remoteDataDir, List<String> remoteDataDirs, List<Integer> weights) {
        checkArgument(
                remoteDataDirs.size() == weights.size(),
                "remoteDataDirs size (%s) must equal weights size (%s)",
                remoteDataDirs.size(),
                weights.size());

        this.remoteDataDir = remoteDataDir;
        this.remoteDataDirs = Collections.unmodifiableList(remoteDataDirs);

        // Convert weights list to array for better performance
        this.weights = new int[weights.size()];
        long sum = 0;
        for (int i = 0; i < weights.size(); i++) {
            this.weights[i] = weights.get(i);
            if (this.weights[i] < 0) {
                throw new ConfigException("Remote directory weights must be non-negative.");
            }
            sum += this.weights[i];
        }
        if (!weights.isEmpty() && sum == 0) {
            throw new ConfigException("At least one remote directory weight must be positive.");
        }
        this.totalWeight = sum;

        // Initialize current weights to 0
        this.currentWeights = new long[remoteDataDirs.size()];
    }

    @Override
    public String nextDataDir() {
        if (remoteDataDirs.isEmpty()) {
            return remoteDataDir;
        }

        synchronized (lock) {
            int selectedIndex = -1;
            long maxCurrentWeight = Long.MIN_VALUE;

            // Step 1 & 2: Add weight to currentWeight and find the max
            for (int i = 0; i < remoteDataDirs.size(); i++) {
                if (weights[i] == 0) {
                    continue;
                }
                currentWeights[i] += weights[i];
                if (currentWeights[i] > maxCurrentWeight) {
                    maxCurrentWeight = currentWeights[i];
                    selectedIndex = i;
                }
            }

            // Step 3: Subtract total weight from selected node's current weight
            currentWeights[selectedIndex] -= totalWeight;

            return remoteDataDirs.get(selectedIndex);
        }
    }
}
