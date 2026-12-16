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

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.server.index.IndexReplicationTestUtils.addSource;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.createTableMetrics;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.createWindow;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.publish;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests per-bucket delivery and page ownership. */
class IndexSendBufferTest {
    private static final TableBucket SOURCE = new TableBucket(1L, 0);
    private static final TableBucket SIBLING = new TableBucket(1L, 1);
    private static final TableBucket TARGET = new TableBucket(2L, 0);
    private final IndexSendBuffer buffer = new IndexSendBuffer(320);

    @Test
    void testPublishSchedulesOnlyNewHeadsAndRetainsAllTargets() {
        List<TableBucket> scheduled = new ArrayList<>();
        buffer.setBucketScheduler((bucket, delay) -> scheduled.add(bucket));
        publish(buffer, 1, createWindow(SOURCE, 2, (owner, bytes) -> {}));
        IndexBatch claim = buffer.tryClaimHead(TARGET);
        IndexReplicationWindow mixed = createWindow(SIBLING, 3, (owner, bytes) -> {});
        publish(buffer, 2, mixed);

        assertThatThrownBy(() -> buffer.removeWindowBatches(Collections.singleton(mixed)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(mixed.tryRetire()).isTrue();
        buffer.removeWindowBatches(Collections.singleton(mixed));
        assertThat(buffer.budget().reservedBytes()).isEqualTo(64);
        assertThat(buffer.removeClaimedBatch(claim)).isTrue();
        assertThat(buffer.budget().reservedBytes()).isZero();
        assertThat(scheduled).containsExactly(TARGET, new TableBucket(2L, 1));
    }

    @Test
    void testBackoffOnlyDelaysFailedBucket() {
        ManualClock clock = new ManualClock();
        IndexReplicationRetryState retry =
                new IndexReplicationRetryState(new ExponentialBackoff(10, 2, 100, 0), clock);
        IndexReplicationWindow head =
                new IndexReplicationWindow(
                        SOURCE,
                        2,
                        retry,
                        addSource(createTableMetrics()).group(),
                        (owner, bytes) -> {});
        IndexReplicationWindow tail = createWindow(SIBLING, 3, (owner, bytes) -> {});
        TableBucket healthy = new TableBucket(2L, 1);
        publish(buffer, 2, head);
        publish(buffer, 2, tail);
        IndexBatch failed = buffer.tryClaimHead(TARGET);
        assertThat(buffer.scheduleRetry(failed)).isTrue();
        assertThat(head.hasWindowFailure()).isTrue();
        assertThat(buffer.tryClaimHead(TARGET)).isNull();
        assertThat(buffer.budget().reservedBytes()).isEqualTo(256);
        for (IndexReplicationWindow window : new IndexReplicationWindow[] {head, tail}) {
            IndexBatch batch = buffer.tryClaimHead(healthy);
            assertThat(batch).isNotNull();
            assertThat(batch.window).isSameAs(window);
            assertThat(buffer.removeClaimedBatch(batch)).isTrue();
        }
        clock.advanceTime(10, TimeUnit.MILLISECONDS);
        assertThat(buffer.tryClaimHead(TARGET)).isSameAs(failed);
        assertThat(buffer.removeClaimedBatch(failed)).isTrue();
        IndexBatch last = buffer.tryClaimHead(TARGET);
        assertThat(last.window).isSameAs(tail);
        assertThat(buffer.removeClaimedBatch(last)).isTrue();
        assertThat(buffer.budget().reservedBytes()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRetiredClaimReleasesOnlyItsOwnPages(boolean success) {
        IndexReplicationWindow old = createWindow(SOURCE, 2, (owner, bytes) -> {});
        publish(buffer, 1, old);
        IndexBatch first = buffer.tryClaimHead(TARGET);
        publish(buffer, 1, createWindow(SIBLING, 3, (owner, bytes) -> {}));
        assertThat(old.tryRetire()).isTrue();
        buffer.removeWindowBatches(Collections.singleton(old));
        IndexBatch next = buffer.tryClaimHead(TARGET);
        assertThat(next).isNotNull();
        assertThat(buffer.budget().reservedBytes()).isEqualTo(128);
        for (int i = 0; i < 2; i++) {
            assertThat(success ? buffer.removeClaimedBatch(first) : buffer.scheduleRetry(first))
                    .isFalse();
            assertThat(buffer.budget().reservedBytes()).isEqualTo(64);
        }
        assertThat(buffer.removeClaimedBatch(next)).isTrue();
        assertThat(buffer.budget().reservedBytes()).isZero();
    }
}
