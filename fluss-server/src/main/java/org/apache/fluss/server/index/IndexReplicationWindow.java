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

package org.apache.fluss.server.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;

import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.util.Collections;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** One index's exclusive source boundary. Retirement and the final ACK compete for completion. */
@ThreadSafe
@Internal
final class IndexReplicationWindow {
    @FunctionalInterface
    interface CompletionListener {
        void onWindowComplete(IndexReplicationWindow window, long acknowledgedPayloadBytes);
    }

    final TableBucket sourceBucket;
    final long windowEndOffset;
    private final IndexReplicationRetryState retryState;
    private final IndexReplicationMetricGroup metrics;
    private final CompletionListener completionListener;
    private Set<TableBucket> targetBuckets = Collections.emptySet();
    private volatile boolean terminal;
    private volatile boolean windowFailed;

    @GuardedBy("this")
    private int unackedBuckets;

    private long payloadBytes;

    IndexReplicationWindow(
            TableBucket sourceBucket,
            long windowEndOffset,
            IndexReplicationRetryState retryState,
            IndexReplicationMetricGroup metrics,
            CompletionListener completionListener) {
        checkArgument(windowEndOffset >= 0, "Negative window end offset");
        this.sourceBucket = checkNotNull(sourceBucket, "sourceBucket");
        this.windowEndOffset = windowEndOffset;
        this.retryState = checkNotNull(retryState, "retryState");
        this.metrics = metrics;
        this.completionListener = checkNotNull(completionListener, "completionListener");
    }

    void recordRequestLatency(long elapsedNanos) {
        if (!metrics.isClosed()) {
            metrics.recordRequestLatency(elapsedNanos);
        }
    }

    Set<TableBucket> targetBuckets() {
        return targetBuckets;
    }

    boolean isActive() {
        return !terminal;
    }

    long nextBatchBackoffNanos(long attempt) {
        return retryState.backoffNanos(attempt);
    }

    long nowNanos() {
        return retryState.nowNanos();
    }

    /** Unlike retry history, this flag applies only to the current payload. */
    boolean hasWindowFailure() {
        return windowFailed;
    }

    /** Initialized by the source before the buffer exposes any batch to senders. */
    void admit(long payloadBytes, Set<TableBucket> targets) {
        this.payloadBytes = payloadBytes;
        unackedBuckets = targets.size();
        targetBuckets = targets;
    }

    void onBatchAcked() {
        synchronized (this) {
            if (terminal || --unackedBuckets != 0) {
                return;
            }
            terminal = true;
        }
        completionListener.onWindowComplete(this, payloadBytes);
    }

    synchronized boolean tryRetire() {
        if (terminal) {
            return false;
        }
        terminal = true;
        return true;
    }

    synchronized boolean recordFailure() {
        if (terminal) {
            return false;
        }
        windowFailed = true;
        retryState.onFailure();
        return true;
    }
}
