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

package org.apache.fluss.lake.writer;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link WriterMemoryPool}. */
class WriterMemoryPoolTest {

    @Test
    void testReservationSpillsTheOwnerHoldingTheMost() throws Exception {
        WriterMemoryPool pool = new WriterMemoryPool(100);
        List<String> spills = new ArrayList<>();
        TestingOwner small = new TestingOwner("small", pool, spills);
        TestingOwner large = new TestingOwner("large", pool, spills);
        small.hold(30);
        large.hold(60);

        // 30 + 60 + 20 > 100: the largest holder spills, even though the small one reserves
        small.hold(20);

        assertThat(spills).containsExactly("large");
        assertThat(pool.used()).isEqualTo(50);
    }

    @Test
    void testReservationSpillsUntilTheBytesFit() throws Exception {
        WriterMemoryPool pool = new WriterMemoryPool(100);
        List<String> spills = new ArrayList<>();
        TestingOwner first = new TestingOwner("first", pool, spills);
        TestingOwner second = new TestingOwner("second", pool, spills);
        first.hold(50);
        second.hold(40);

        TestingOwner third = new TestingOwner("third", pool, spills);
        third.hold(95);

        assertThat(spills).containsExactly("first", "second");
        assertThat(pool.used()).isEqualTo(95);
    }

    @Test
    void testReservationExceedsTheCapacityWhenNothingIsLeftToSpill() throws Exception {
        WriterMemoryPool pool = new WriterMemoryPool(100);
        List<String> spills = new ArrayList<>();
        TestingOwner owner = new TestingOwner("owner", pool, spills);

        // a single record larger than the pool
        owner.hold(150);

        assertThat(spills).isEmpty();
        assertThat(pool.used()).isEqualTo(150);
        owner.spill();
        assertThat(pool.used()).isZero();
    }

    @Test
    void testReservationStopsSpillingWhenASpillReleasesNothing() throws Exception {
        WriterMemoryPool pool = new WriterMemoryPool(100);
        List<String> spills = new ArrayList<>();
        TestingOwner stuck = new TestingOwner("stuck", pool, spills, false);
        stuck.hold(80);

        // the spill releases nothing but the owner still reports 80 spillable bytes
        stuck.hold(30);

        assertThat(spills).containsExactly("stuck");
        assertThat(pool.used()).isEqualTo(110);
    }

    @Test
    void testInvalidArguments() {
        assertThatThrownBy(() -> new WriterMemoryPool(0))
                .isInstanceOf(IllegalArgumentException.class);
        WriterMemoryPool pool = new WriterMemoryPool(10);
        assertThatThrownBy(() -> pool.release(1)).isInstanceOf(IllegalArgumentException.class);
    }

    /** An owner that holds what it reserved until it spills, unless its spills release nothing. */
    private static class TestingOwner implements WriterMemoryPool.MemoryOwner {
        private final String name;
        private final WriterMemoryPool pool;
        private final List<String> spills;
        private final boolean releasesOnSpill;
        private long held;

        private TestingOwner(String name, WriterMemoryPool pool, List<String> spills) {
            this(name, pool, spills, true);
        }

        private TestingOwner(
                String name, WriterMemoryPool pool, List<String> spills, boolean releasesOnSpill) {
            this.name = name;
            this.pool = pool;
            this.spills = spills;
            this.releasesOnSpill = releasesOnSpill;
            pool.register(this);
        }

        void hold(long bytes) throws Exception {
            pool.reserve(this, bytes);
            held += bytes;
        }

        @Override
        public long spillableBytes() {
            return held;
        }

        @Override
        public void spill() {
            spills.add(name);
            if (releasesOnSpill) {
                pool.release(held);
                held = 0;
            }
        }
    }
}
