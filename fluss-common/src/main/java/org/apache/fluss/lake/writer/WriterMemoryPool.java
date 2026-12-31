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

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.annotation.VisibleForTesting;

import java.io.IOException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Heap memory the lake writers of a tiering task share. When a reservation does not fit, the writer
 * that holds the most spills to local disk, which may be the reserving writer itself. All writers
 * of a pool run on one thread.
 *
 * @since 1.1
 */
@PublicEvolving
public final class WriterMemoryPool {

    /** A writer that holds memory of the pool and can spill it. */
    public interface MemoryOwner {

        /** Returns the bytes {@link #spill()} would release. */
        long spillableBytes();

        /** Spills what the owner holds to local disk and releases its memory. */
        void spill() throws IOException;
    }

    private final long capacity;
    private final Set<MemoryOwner> owners = Collections.newSetFromMap(new IdentityHashMap<>());
    private long used;

    public WriterMemoryPool(long capacityBytes) {
        checkArgument(capacityBytes > 0, "The capacity must be positive: %s", capacityBytes);
        this.capacity = capacityBytes;
    }

    /** Returns the bytes the owners may hold together. */
    public long capacity() {
        return capacity;
    }

    /** Returns the bytes the owners hold. */
    @VisibleForTesting
    public synchronized long used() {
        return used;
    }

    /** Registers an owner the pool may ask to spill. */
    public synchronized void register(MemoryOwner owner) {
        owners.add(owner);
    }

    /** Unregisters an owner, which must have released its memory. */
    public synchronized void unregister(MemoryOwner owner) {
        owners.remove(owner);
    }

    /**
     * Reserves {@code bytes} for {@code requester}, spilling the largest owners until they fit. If
     * nothing is left to spill, or a spill releases nothing, the pool stops spilling and the
     * reservation exceeds the capacity.
     *
     * @param requester the owner the bytes are for; it is neither preferred nor spared, so if it is
     *     registered and holds the most, it spills during its own reservation
     * @param bytes the bytes to reserve
     * @throws IOException if a spill fails
     */
    public synchronized void reserve(MemoryOwner requester, long bytes) throws IOException {
        checkArgument(bytes >= 0, "Cannot reserve %s bytes.", bytes);
        while (used + bytes > capacity) {
            MemoryOwner largest = null;
            long most = 0;
            for (MemoryOwner owner : owners) {
                long spillable = owner.spillableBytes();
                if (spillable > most) {
                    most = spillable;
                    largest = owner;
                }
            }
            if (largest == null) {
                break;
            }
            long usedBeforeSpill = used;
            largest.spill();
            // an owner that still reports what it did not release would be picked again forever
            if (used >= usedBeforeSpill) {
                break;
            }
        }
        used += bytes;
    }

    /** Releases bytes an owner reserved. */
    public synchronized void release(long bytes) {
        checkArgument(bytes >= 0 && bytes <= used, "Cannot release %s of %s bytes.", bytes, used);
        used -= bytes;
    }
}
