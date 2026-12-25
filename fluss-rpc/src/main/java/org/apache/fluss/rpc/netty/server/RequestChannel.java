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

package org.apache.fluss.rpc.netty.server;

import org.apache.fluss.annotation.VisibleForTesting;

import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * A worker's view of the per-connection request queues in a listener resource group.
 *
 * <p>Workers share a {@link ChannelGroup} for admission. Each worker locks its own ready queue,
 * running connection and owned FIFOs. Steals take both locks in worker index order. Group admission
 * and resume callbacks run outside worker locks. Local capacity checks may acquire the owner lock.
 *
 * <ul>
 *   <li>Each TCP {@link Connection} has its own FIFO and at most one synchronous request in flight
 *       ({@code running == connection}), preserving per-connection ordering without pinning a
 *       connection to one worker.
 *   <li>Idle workers poll their own {@code ready} queue first and otherwise prefer the oldest
 *       observed eligible ready connection ({@code readyOrder}) when stealing from another worker,
 *       transferring {@code connection.owner} without moving the Netty EventLoop.
 *   <li>Admission bounds queued requests plus EventLoop pre-reserved slots by {@code
 *       group.capacity}, while each connection's FIFO is bounded by {@code
 *       maxPendingPerConnection}.
 * </ul>
 */
@ThreadSafe
public class RequestChannel {
    private static final int SLOT_NONE = 0;
    private static final int SLOT_WAITING = 1;
    private static final int SLOT_RESERVED = 2;

    final ChannelGroup group;
    @VisibleForTesting final ReentrantLock lock = new ReentrantLock();
    private final Condition available = lock.newCondition();
    private final ArrayDeque<Connection> ready = new ArrayDeque<>();
    private Connection running;
    private final int workerIndex;
    private volatile int queued;
    private volatile boolean waiting;
    private volatile boolean stealable;
    private volatile long oldestStealableOrder;

    /** Creates a standalone request channel. */
    @VisibleForTesting
    public RequestChannel(int queueCapacity) {
        this(new ChannelGroup(1, queueCapacity, queueCapacity), 0);
        group.workers[0] = this;
    }

    private RequestChannel(ChannelGroup group, int workerIndex) {
        this.workerIndex = workerIndex;
        this.group = group;
    }

    static ChannelGroup forGroup(int workers, int capacity, int maxPendingPerConnection) {
        ChannelGroup group = new ChannelGroup(workers, capacity, maxPendingPerConnection);
        RequestChannel[] channels = group.workers;
        for (int i = 0; i < workers; i++) {
            channels[i] = new RequestChannel(group, i);
        }
        return group;
    }

    /** Claims a connection head and advances that connection only after synchronous completion. */
    public RpcRequest pollRequest(long timeoutMs) {
        long remaining = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (true) {
            RpcRequest request = tryClaim(this);
            if (request != null) {
                return request;
            }
            request = trySteal();
            if (request != null) {
                return request;
            }
            lock.lock();
            try {
                if (!ready.isEmpty()) {
                    continue;
                }
                if (group.closed) {
                    return ShutdownRequest.INSTANCE;
                }
                if (remaining <= 0) {
                    return null;
                }
                setWaiting(true);
                try {
                    // Publish waiting before checking for donors, paired with makeReady's
                    // publication of stealable work before checking waitingCount.
                    if (group.stealableCount.get() > 0) {
                        continue;
                    }
                    remaining = available.awaitNanos(remaining);
                } finally {
                    setWaiting(false);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            } finally {
                lock.unlock();
            }
        }
    }

    /** Makes the next request from the claimed connection eligible to run. */
    public void requestFinished() {
        boolean wake = false;
        lock.lock();
        try {
            Connection connection = running;
            running = null;
            if (!connection.pending.isEmpty()) {
                wake = makeReady(connection);
            } else {
                updateStealableState();
            }
        } finally {
            lock.unlock();
        }
        if (wake) {
            group.wakeOneIdleWorker();
        }
    }

    /** Returns the number of requests queued for this worker. */
    public int requestsCount() {
        return queued;
    }

    Connection newConnection(Runnable onResume) {
        return new Connection(this, onResume);
    }

    private boolean makeReady(Connection connection) {
        connection.readyOrder = group.nextReadyOrder.getAndIncrement();
        ready.addLast(connection);
        updateStealableState();
        if (waiting) {
            signal();
            return false;
        }
        return stealable && group.waitingCount.get() > 0;
    }

    private RpcRequest trySteal() {
        while (group.stealableCount.get() > 0) {
            RequestChannel donor = null;
            long oldest = Long.MAX_VALUE;
            for (RequestChannel worker : group.workers) {
                if (worker != this && worker.stealable) {
                    long order = worker.oldestStealableOrder;
                    if (donor == null || order < oldest) {
                        oldest = order;
                        donor = worker;
                    }
                }
            }
            if (donor == null) {
                return null;
            }
            RpcRequest request = tryClaim(donor);
            if (request != null) {
                return request;
            }
        }
        return null;
    }

    private RpcRequest tryClaim(RequestChannel donor) {
        RequestChannel first = workerIndex <= donor.workerIndex ? this : donor;
        RequestChannel second = first == this ? donor : this;
        Connection connection;
        RpcRequest request;
        boolean wasFull;
        boolean wasWaitingForLocal;
        first.lock.lock();
        if (second != first) {
            second.lock.lock();
        }
        try {
            checkState(running == null, "Previous request has not finished.");
            if (!ready.isEmpty()) {
                connection = ready.removeFirst();
            } else {
                if (donor == this) {
                    return null;
                }
                connection = donor.peekStealableConnection();
                if (connection == null) {
                    return null;
                }
                donor.ready.removeFirstOccurrence(connection);
                donor.queued -= connection.pendingCount;
                queued += connection.pendingCount;
                connection.owner = this;
                donor.updateStealableState();
            }
            running = connection;
            queued--;
            wasFull = connection.pendingCount == group.maxPendingPerConnection;
            wasWaitingForLocal = connection.waitingForLocalSlot;
            connection.waitingForLocalSlot = false;
            request = connection.pending.removeFirst();
            connection.pendingCount = connection.pending.size();
            updateStealableState();
        } finally {
            if (second != first) {
                second.lock.unlock();
            }
            first.lock.unlock();
        }
        group.releaseQueueSlot(connection, wasFull, wasWaitingForLocal);
        // A worker woken to steal may have claimed local work instead. Wake another thief.
        group.wakeIdleWorkerIfStealable();
        return request;
    }

    private void updateStealableState() {
        Connection candidate = peekStealableConnection();
        if (candidate != null) {
            oldestStealableOrder = candidate.readyOrder;
        }
        if (stealable != (candidate != null)) {
            stealable = candidate != null;
            group.stealableCount.addAndGet(stealable ? 1 : -1);
        }
    }

    private Connection peekStealableConnection() {
        if (running != null) {
            return ready.peekFirst();
        }
        if (ready.size() < 2) {
            return null;
        }
        // Leave the oldest ready connection for this worker while it is between requests (or
        // signalled and waking up), so stealing cannot strand it idle.
        Iterator<Connection> candidates = ready.iterator();
        candidates.next();
        return candidates.next();
    }

    private void setWaiting(boolean value) {
        if (waiting != value) {
            waiting = value;
            group.waitingCount.addAndGet(value ? 1 : -1);
        }
    }

    private void signal() {
        setWaiting(false);
        available.signal();
    }

    enum EnqueueResult {
        ACCEPTED,
        CONNECTION_LIMIT_REACHED,
        CLOSED
    }

    /** The FIFO and current worker assignment for one TCP connection. */
    static class Connection {
        private final ChannelGroup group;
        private final ArrayDeque<RpcRequest> pending = new ArrayDeque<>(1);
        private final Runnable onResume;
        private volatile RequestChannel owner;
        private volatile int pendingCount;
        private long readyOrder;
        private boolean waitingForLocalSlot;
        // Only this connection's EventLoop calls tryAcquireSlot and enqueue, so admission has
        // a single producer even when workers grant slots concurrently.
        private final AtomicInteger slotState = new AtomicInteger(SLOT_NONE);
        private volatile boolean closed;

        Connection(RequestChannel owner, Runnable onResume) {
            this.group = owner.group;
            this.owner = owner;
            this.onResume = onResume;
        }

        /**
         * Reserves a group slot before parsing, or takes the slot granted before resumption.
         * Enqueue transfers it to the FIFO without charging twice; releaseSlot or close returns an
         * unused reservation.
         */
        boolean tryAcquireSlot() {
            if (group.closed || closed) {
                return false;
            }
            int state = slotState.get();
            if (state == SLOT_RESERVED) {
                return true;
            }
            if (state == SLOT_WAITING) {
                return false;
            }
            // Only the EventLoop enqueues, so pendingCount can only decrease concurrently.
            if (pendingCount >= group.maxPendingPerConnection) {
                RequestChannel current = lockOwner();
                try {
                    if (pending.size() == group.maxPendingPerConnection) {
                        waitingForLocalSlot = true;
                        slotState.set(SLOT_WAITING);
                        if (closed || group.closed) {
                            slotState.compareAndSet(SLOT_WAITING, SLOT_NONE);
                        }
                        return false;
                    }
                } finally {
                    current.lock.unlock();
                }
            }
            if (!group.tryReserve(this)) {
                return group.awaitSlot(this);
            }
            if (group.closed || closed) {
                releaseSlot();
                return false;
            }
            return true;
        }

        private RequestChannel lockOwner() {
            while (true) {
                RequestChannel current = owner;
                current.lock.lock();
                if (owner == current) {
                    return current;
                }
                current.lock.unlock();
            }
        }

        EnqueueResult enqueue(RpcRequest request) {
            RequestChannel current = lockOwner();
            boolean wake = false;
            boolean rejected = false;
            try {
                boolean reserved = slotState.compareAndSet(SLOT_RESERVED, SLOT_NONE);
                if (group.closed || closed) {
                    rejected = reserved;
                    return EnqueueResult.CLOSED;
                }
                checkState(reserved, "Request has no reserved slot.");
                pending.addLast(request);
                int size = pending.size();
                pendingCount = size;
                current.queued++;
                if (size == 1 && current.running != this) {
                    wake = current.makeReady(this);
                }
                if (size == group.maxPendingPerConnection) {
                    return EnqueueResult.CONNECTION_LIMIT_REACHED;
                }
                return EnqueueResult.ACCEPTED;
            } finally {
                current.lock.unlock();
                if (rejected) {
                    group.releaseOneSlot();
                } else if (wake) {
                    group.wakeOneIdleWorker();
                }
            }
        }

        void releaseSlot() {
            group.releaseReservedSlot(this);
        }

        boolean hasLocalCapacity() {
            return !group.closed && !closed && pendingCount < group.maxPendingPerConnection;
        }

        void close() {
            boolean released;
            group.admissionLock.lock();
            try {
                closed = true;
                group.removeWaiter(this);
                released = slotState.getAndSet(SLOT_NONE) == SLOT_RESERVED;
            } finally {
                group.admissionLock.unlock();
            }
            if (released) {
                group.releaseOneSlot();
            }
        }
    }

    static final class ChannelGroup {
        @VisibleForTesting final ReentrantLock admissionLock = new ReentrantLock();
        final RequestChannel[] workers;
        private final int capacity;
        private final int maxPendingPerConnection;
        private final LinkedHashSet<Connection> slotWaiters = new LinkedHashSet<>();
        private volatile boolean hasSlotWaiters;
        private final AtomicInteger usedSlots = new AtomicInteger();
        private final AtomicInteger waitingCount = new AtomicInteger();
        private final AtomicInteger stealableCount = new AtomicInteger();
        private final AtomicLong nextReadyOrder = new AtomicLong();
        private volatile boolean closed;

        private ChannelGroup(int workers, int capacity, int maxPendingPerConnection) {
            this.workers = new RequestChannel[workers];
            this.capacity = Math.max(1, capacity);
            this.maxPendingPerConnection = Math.max(1, maxPendingPerConnection);
        }

        int requestsCount() {
            // This lock-free metric read is approximate during concurrent queue updates,
            // including work stealing.
            int total = 0;
            for (RequestChannel worker : workers) {
                total += worker.queued;
            }
            return total;
        }

        void close() {
            admissionLock.lock();
            try {
                closed = true;
                for (Connection waiter : slotWaiters) {
                    waiter.slotState.set(SLOT_NONE);
                }
                slotWaiters.clear();
                hasSlotWaiters = false;
            } finally {
                admissionLock.unlock();
            }
            for (RequestChannel worker : workers) {
                worker.lock.lock();
                try {
                    worker.signal();
                } finally {
                    worker.lock.unlock();
                }
            }
        }

        private void wakeIdleWorkerIfStealable() {
            if (stealableCount.get() > 0 && waitingCount.get() > 0) {
                wakeOneIdleWorker();
            }
        }

        private void wakeOneIdleWorker() {
            for (RequestChannel worker : workers) {
                if (worker.waiting) {
                    worker.lock.lock();
                    try {
                        if (worker.waiting) {
                            worker.signal();
                            return;
                        }
                    } finally {
                        worker.lock.unlock();
                    }
                }
            }
        }

        private boolean tryReserve(Connection connection) {
            // An in-progress reservation may overtake a newly registered waiter. Subsequent
            // attempts defer to the waiter queue once hasSlotWaiters is published.
            while (!hasSlotWaiters) {
                int current = usedSlots.get();
                if (current >= capacity) {
                    return false;
                }
                if (usedSlots.compareAndSet(current, current + 1)) {
                    connection.slotState.set(SLOT_RESERVED);
                    return true;
                }
            }
            return false;
        }

        private boolean awaitSlot(Connection connection) {
            admissionLock.lock();
            try {
                if (closed || connection.closed) {
                    return false;
                }
                if (tryReserve(connection)) {
                    return true;
                }
                connection.slotState.set(SLOT_WAITING);
                slotWaiters.add(connection);
                hasSlotWaiters = true;
                if (slotWaiters.size() == 1 && tryGrantSlot(connection)) {
                    return true;
                }
            } finally {
                admissionLock.unlock();
            }
            grantWaitingSlots();
            return false;
        }

        private void releaseReservedSlot(Connection connection) {
            if (connection.slotState.compareAndSet(SLOT_RESERVED, SLOT_NONE)) {
                releaseOneSlot();
            }
        }

        private void releaseQueueSlot(
                Connection connection, boolean wasFull, boolean wasWaitingForLocal) {
            if (wasFull && wasWaitingForLocal) {
                admissionLock.lock();
                try {
                    // An already buffered frame competes in arrival order with other waiters.
                    if (!closed && !connection.closed) {
                        slotWaiters.add(connection);
                        hasSlotWaiters = true;
                    } else {
                        connection.slotState.compareAndSet(SLOT_WAITING, SLOT_NONE);
                    }
                    usedSlots.decrementAndGet();
                } finally {
                    admissionLock.unlock();
                }
                grantWaitingSlots();
                return;
            }
            releaseOneSlot();
            if (wasFull && !closed && !connection.closed) {
                // Resume socket reads without reserving a slot for a possibly idle connection.
                if (!scheduleResume(connection)) {
                    connection.close();
                }
            }
        }

        private void releaseOneSlot() {
            usedSlots.decrementAndGet();
            if (hasSlotWaiters) {
                grantWaitingSlots();
            }
        }

        private void removeWaiter(Connection connection) {
            slotWaiters.remove(connection);
            hasSlotWaiters = !slotWaiters.isEmpty();
        }

        private boolean tryGrantSlot(Connection connection) {
            while (true) {
                int current = usedSlots.get();
                if (current >= capacity) {
                    return false;
                }
                if (usedSlots.compareAndSet(current, current + 1)) {
                    connection.slotState.set(SLOT_RESERVED);
                    removeWaiter(connection);
                    return true;
                }
            }
        }

        private void grantWaitingSlots() {
            while (!closed && hasSlotWaiters && usedSlots.get() < capacity) {
                Connection connection;
                admissionLock.lock();
                try {
                    if (closed || slotWaiters.isEmpty()) {
                        return;
                    }
                    connection = slotWaiters.iterator().next();
                    if (!tryGrantSlot(connection)) {
                        return;
                    }
                } finally {
                    admissionLock.unlock();
                }
                if (!scheduleResume(connection)
                        && connection.slotState.compareAndSet(SLOT_RESERVED, SLOT_NONE)) {
                    usedSlots.decrementAndGet();
                }
            }
        }

        private boolean scheduleResume(Connection connection) {
            try {
                connection.onResume.run();
                return true;
            } catch (RejectedExecutionException ignored) {
                connection.closed = true;
                return false;
            }
        }
    }
}
