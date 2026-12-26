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

package org.apache.fluss.server.tablet;

import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.testutils.common.OneShotLatch;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.Test;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.apache.fluss.utils.function.ThrowingConsumer.unchecked;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests bounded admission and throttling of partition metadata refreshes. */
class PartitionMetadataRefresherTest {
    @Test
    void testDeduplicatesPendingAndRecentlyFailedRefreshes() throws Exception {
        ManualClock clock = new ManualClock();
        PhysicalTablePath missing = PhysicalTablePath.of("db", "table", "missing");
        PhysicalTablePath sibling = PhysicalTablePath.of("db", "table", "sibling");
        PhysicalTablePath overflow = PhysicalTablePath.of("db", "table", "overflow");
        BlockingQueue<PhysicalTablePath> started = new LinkedBlockingQueue<>();
        OneShotLatch unblock = new OneShotLatch();
        Consumer<PhysicalTablePath> refresh =
                unchecked(
                        path -> {
                            started.add(path);
                            if (path.equals(missing)) {
                                unblock.await(10, TimeUnit.SECONDS);
                                throw new PartitionNotExistException("Missing partition");
                            }
                        });
        PartitionMetadataRefresher refresher = new PartitionMetadataRefresher(refresh, clock, 1);
        try {
            assertThat(refresher.refreshAsync(missing)).isTrue();
            assertThat(started.poll(10, TimeUnit.SECONDS)).isEqualTo(missing);
            assertThat(refresher.refreshAsync(missing)).isFalse();
            assertThat(refresher.refreshAsync(sibling)).isTrue();
            assertThat(refresher.refreshAsync(overflow)).isFalse();

            unblock.trigger();
            assertThat(started.poll(10, TimeUnit.SECONDS)).isEqualTo(sibling);
            assertThat(refresher.refreshAsync(missing)).isFalse();
            assertThat(refresher.refreshAsync(overflow)).isTrue();
            assertThat(started.poll(10, TimeUnit.SECONDS)).isEqualTo(overflow);

            clock.advanceTime(1, TimeUnit.SECONDS);
            assertThat(refresher.refreshAsync(missing)).isTrue();
            assertThat(started.poll(10, TimeUnit.SECONDS)).isEqualTo(missing);
        } finally {
            refresher.close();
        }
        clock.advanceTime(1, TimeUnit.SECONDS);
        assertThat(refresher.refreshAsync(sibling)).isFalse();
    }
}
