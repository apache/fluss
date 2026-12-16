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
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.Clock;

import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.util.concurrent.TimeUnit;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Retry history survives yielding and rebuilding the payload from the source WAL. */
@ThreadSafe
@Internal
final class IndexReplicationRetryState {
    private final ExponentialBackoff backoff;
    private final Clock clock;

    @GuardedBy("this")
    private long attempts;

    @GuardedBy("this")
    private long failureStartNanos;

    private volatile long deadlineNanos;

    IndexReplicationRetryState(ExponentialBackoff backoff, Clock clock) {
        this.backoff = checkNotNull(backoff, "backoff");
        this.clock = checkNotNull(clock, "clock");
        deadlineNanos = clock.nanoseconds();
    }

    long backoffNanos(long attempt) {
        return TimeUnit.MILLISECONDS.toNanos(backoff.backoff(attempt));
    }

    long nowNanos() {
        return clock.nanoseconds();
    }

    /** Coalesce failures of sibling buckets within one backoff window. */
    synchronized void onFailure() {
        long now = clock.nanoseconds();
        if (attempts == 0) {
            failureStartNanos = now;
        } else if (deadlineNanos - now > 0) {
            return;
        }
        deadlineNanos = now + TimeUnit.MILLISECONDS.toNanos(backoff.backoff(attempts++));
    }

    long remainingDelayNanos() {
        return Math.max(0, deadlineNanos - clock.nanoseconds());
    }

    synchronized boolean hasFailure() {
        return attempts > 0;
    }

    /** Yield if waiting for the next retry would exhaust payload retention. */
    synchronized boolean shouldYieldPayload(long payloadRetentionTargetNanos) {
        long now = clock.nanoseconds();
        long remainingDelayNanos = Math.max(0L, deadlineNanos - now);
        return attempts > 0
                && now - failureStartNanos >= payloadRetentionTargetNanos - remainingDelayNanos;
    }

    synchronized void deferRetryAfterYield() {
        long delay = TimeUnit.MILLISECONDS.toNanos(backoff.backoff(attempts - 1));
        long now = clock.nanoseconds();
        deadlineNanos = now + Math.max(deadlineNanos - now, delay);
    }

    synchronized void reset() {
        attempts = 0;
        failureStartNanos = 0;
        deadlineNanos = clock.nanoseconds();
    }
}
