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

import org.apache.fluss.exception.RecordTooLargeException;
import org.apache.fluss.server.index.IndexBufferBudget.BufferFullException;
import org.apache.fluss.server.index.IndexBufferBudget.Reservation;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests page accounting independently of send ordering. */
class IndexBufferBudgetTest {
    @Test
    void testReservationRollbackAndCapacityWakeup() {
        IndexBufferBudget budget = new IndexBufferBudget(128);
        AtomicInteger wakeups = new AtomicInteger();
        budget.setCapacityListener(wakeups::incrementAndGet);
        try (Reservation first = budget.newReservation();
                Reservation second = budget.newReservation()) {
            first.allocatePage(64);
            second.allocatePage(64);
            assertThat(budget.reservedBytes()).isEqualTo(128);
            assertThatThrownBy(() -> first.allocatePage(64))
                    .isInstanceOf(BufferFullException.class);
            assertThatThrownBy(() -> first.allocatePage(65))
                    .isInstanceOf(RecordTooLargeException.class);
            assertThat(budget.requestCapacityWakeupIfInsufficient(64)).isTrue();
            first.close();
            assertThat(wakeups).hasValue(1);
            assertThat(budget.reservedBytes()).isEqualTo(64);
            assertThat(budget.requestCapacityWakeupIfInsufficient(64)).isFalse();
        }
        assertThat(budget.reservedBytes()).isZero();
        assertThat(wakeups).hasValue(1);
        assertThatThrownBy(() -> budget.release(1)).isInstanceOf(IllegalStateException.class);
    }
}
