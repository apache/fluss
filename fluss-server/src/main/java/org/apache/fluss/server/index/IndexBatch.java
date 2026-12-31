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
import org.apache.fluss.record.bytesview.BytesView;

import javax.annotation.concurrent.ThreadSafe;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * One target bucket's payload. A sender holding a claim keeps the pages charged even if the window
 * is retired and the batch leaves the queue.
 */
@Internal
@ThreadSafe
final class IndexBatch {
    final TableBucket targetBucket;
    final BytesView records;
    final long retainedBytes;
    final IndexReplicationWindow window;

    private final AtomicBoolean budgetReleased = new AtomicBoolean(false);
    private long retryAttempts;
    private volatile long retryDeadlineNanos;

    IndexBatch(
            TableBucket targetBucket,
            BytesView records,
            long retainedBytes,
            IndexReplicationWindow window) {
        this.targetBucket = checkNotNull(targetBucket);
        this.records = checkNotNull(records);
        checkArgument(
                retainedBytes >= records.getBytesLength(), "Retained pages must cover the payload");
        this.retainedBytes = retainedBytes;
        this.window = checkNotNull(window);
    }

    long takeRetainedBytesForRelease() {
        return budgetReleased.compareAndSet(false, true) ? retainedBytes : 0L;
    }

    long recordRetryFailure() {
        long delayNanos = window.nextBatchBackoffNanos(retryAttempts++);
        retryDeadlineNanos = window.nowNanos() + delayNanos;
        return delayNanos;
    }

    long remainingRetryDelayNanos() {
        long deadline = retryDeadlineNanos;
        return deadline == 0L ? 0L : Math.max(0L, deadline - window.nowNanos());
    }
}
