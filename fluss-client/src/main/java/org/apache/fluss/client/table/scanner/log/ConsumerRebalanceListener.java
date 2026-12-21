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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.metadata.TableBucket;

import java.util.Collection;

/**
 * Receives incremental assignment changes on the thread calling {@code poll(...)}, {@code
 * stopConsume()} or {@code close()}. Retained buckets are excluded from callbacks. Callbacks may
 * inspect positions, commit offsets or seek, but must not call {@code poll(...)}, {@code
 * consume(...)}, {@code stopConsume()} or {@code close()}.
 */
@PublicEvolving
public interface ConsumerRebalanceListener {

    /**
     * Called before ownership is released, after any final automatic commit. The scanner still
     * accepts synchronous commits for these buckets.
     */
    void onBucketsRevoked(Collection<TableBucket> buckets);

    /**
     * Called after the new buckets are registered. Use seek to override their starting positions.
     */
    void onBucketsAssigned(Collection<TableBucket> buckets);

    /**
     * Called when ownership has already been lost. Avoid committing offsets in this callback since
     * another member may already own the buckets.
     */
    default void onBucketsLost(Collection<TableBucket> buckets) {
        onBucketsRevoked(buckets);
    }
}
