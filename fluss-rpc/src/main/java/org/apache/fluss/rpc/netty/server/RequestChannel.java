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

import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayDeque;
import java.util.BitSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * A worker's view of the per-connection request queues in a listener resource group.
 *
 * <p>All workers in a listener resource group share one {@link ChannelGroup} and lock:
 *
 * <ul>
 *   <li>Each TCP {@link Connection} has its own FIFO and at most one synchronous request in flight
 *       ({@code running == connection}), preserving per-connection ordering without pinning a
 *       connection to one worker.
 *   <li>Idle workers poll their own {@code ready} queue first and otherwise steal the oldest
 *       eligible ready connection ({@code readyOrder}) from another worker, transferring {@code
 *       connection.owner} without moving the Netty EventLoop.
 *   <li>Admission bounds queued requests plus EventLoop pre-reserved slots by {@code
 *       group.capacity}, while each connection's FIFO is bounded by {@code
 *       maxPendingPerConnection}.
 * </ul>
 */
@ThreadSafe
public class RequestChannel {
    final ChannelGroup group;
    private final Condition available;
    private final ArrayDeque<Connection> ready = new ArrayDeque<>();
    private Connection running;
    private final int workerIndex;
    // Updates still use the group lock. Per-worker gauges read a single snapshot.
    private volatile int queued;

    /** Creates a standalone request channel. */
    public RequestChannel(int queueCapacity) {
        this(new ChannelGroup(1, queueCapacity, queueCapacity), 0);
        group.workers[0] = this;
    }

    private RequestChannel(ChannelGroup group, int workerIndex) {
        this.workerIndex = workerIndex;
        this.group = group;
        this.available = group.lock.newCondition();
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
        group.lock.lock();
        try {
            checkState(running == null, "Previous request has not finished.");
            long remaining = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            Connection connection;
            while ((connection = claimReady()) == null) {
                if (group.closed) {
                    return ShutdownRequest.INSTANCE;
                }
                if (remaining <= 0) {
                    return null;
                }
                group.waitingWorkers.set(workerIndex);
                try {
                    remaining = available.awaitNanos(remaining);
                } finally {
                    group.waitingWorkers.clear(workerIndex);
                }
            }
            running = connection;
            queued--;
            // A worker woken to steal may have claimed local work instead. Wake another thief.
            wakeIdleWorkerIfStealable();
            boolean wasFull = connection.pending.size() == group.maxPendingPerConnection;
            RpcRequest request = connection.pending.removeFirst();
            // Slots bound queued/reserved work rather than worker execution (already capped by
            // worker count), so release on claim to allow pipelining; requestFinished() enforces
            // the single-in-flight ordering per connection.
            group.releaseQueueSlot(connection, wasFull);
            return request;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } finally {
            group.lock.unlock();
        }
    }

    /** Makes the next request from the claimed connection eligible to run. */
    public void requestFinished() {
        group.lock.lock();
        try {
            Connection connection = running;
            running = null;
            if (!connection.pending.isEmpty()) {
                makeReady(connection);
            } else {
                updateStealableState();
            }
        } finally {
            group.lock.unlock();
        }
    }

    /** Returns the number of requests queued for this worker. */
    public int requestsCount() {
        return queued;
    }

    Connection newConnection(Runnable onResume) {
        return new Connection(this, onResume);
    }

    private void makeReady(Connection connection) {
        connection.readyOrder = group.nextReadyOrder++;
        ready.addLast(connection);
        boolean stealable = updateStealableState();
        if (group.waitingWorkers.get(workerIndex)) {
            signal();
        } else if (stealable) {
            wakeIdleWorkerIfStealable();
        }
    }

    private Connection claimReady() {
        if (!ready.isEmpty()) {
            return ready.removeFirst();
        }
        Connection oldest = null;
        BitSet donors = group.stealableWorkers;
        for (int i = donors.nextSetBit(0); i >= 0; i = donors.nextSetBit(i + 1)) {
            Connection candidate = group.workers[i].peekStealableConnection();
            if (oldest == null || candidate.readyOrder < oldest.readyOrder) {
                oldest = candidate;
            }
        }
        if (oldest != null) {
            RequestChannel donor = oldest.owner;
            donor.ready.removeFirstOccurrence(oldest);
            donor.updateStealableState();
            int pending = oldest.pending.size();
            donor.queued -= pending;
            queued += pending;
            oldest.owner = this;
            return oldest;
        }
        return null;
    }

    // Claiming local work replaces one ready connection with one running connection,
    // so the donor set changes only on enqueue, completion or a steal from this worker.
    private boolean updateStealableState() {
        boolean stealable = ready.size() > (running == null ? 1 : 0);
        group.stealableWorkers.set(workerIndex, stealable);
        return stealable;
    }

    private Connection peekStealableConnection() {
        if (running != null) {
            return ready.getFirst();
        }
        // Leave the oldest ready connection for this worker while it is between requests (or
        // signalled and waking up), so stealing cannot strand it idle.
        Iterator<Connection> candidates = ready.iterator();
        candidates.next();
        return candidates.next();
    }

    private void wakeIdleWorkerIfStealable() {
        if (group.stealableWorkers.isEmpty()) {
            return;
        }
        int idle = group.waitingWorkers.nextSetBit(0);
        if (idle >= 0) {
            group.workers[idle].signal();
        }
    }

    private void signal() {
        group.waitingWorkers.clear(workerIndex);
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
        private RequestChannel owner;
        private long readyOrder;
        private boolean waitingForLocalSlot;
        // Includes slots granted before the EventLoop runs its resume task.
        private boolean slotReserved;
        private boolean closed;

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
            group.lock.lock();
            try {
                if (group.closed || closed) {
                    return false;
                }
                if (slotReserved) {
                    return true;
                }
                if (pending.size() == group.maxPendingPerConnection) {
                    waitingForLocalSlot = true;
                } else if (group.usedSlots == group.capacity) {
                    group.slotWaiters.add(this);
                } else {
                    group.reserveSlot(this);
                    return true;
                }
                return false;
            } finally {
                group.lock.unlock();
            }
        }

        EnqueueResult enqueue(RpcRequest request) {
            group.lock.lock();
            try {
                if (group.closed || closed) {
                    group.releaseReservedSlot(this);
                    return EnqueueResult.CLOSED;
                }
                checkState(slotReserved, "Request has no reserved slot.");
                slotReserved = false;
                pending.addLast(request);
                int size = pending.size();
                owner.queued++;
                if (size == 1 && owner.running != this) {
                    owner.makeReady(this);
                }
                if (size == group.maxPendingPerConnection) {
                    return EnqueueResult.CONNECTION_LIMIT_REACHED;
                }
                return EnqueueResult.ACCEPTED;
            } finally {
                group.lock.unlock();
            }
        }

        void releaseSlot() {
            group.lock.lock();
            try {
                group.releaseReservedSlot(this);
            } finally {
                group.lock.unlock();
            }
        }

        boolean hasLocalCapacity() {
            group.lock.lock();
            try {
                return !group.closed && !closed && pending.size() < group.maxPendingPerConnection;
            } finally {
                group.lock.unlock();
            }
        }

        void close() {
            group.lock.lock();
            try {
                group.slotWaiters.remove(this);
                closed = true;
                group.releaseReservedSlot(this);
            } finally {
                group.lock.unlock();
            }
        }
    }

    static final class ChannelGroup {
        private final ReentrantLock lock = new ReentrantLock();
        final RequestChannel[] workers;
        private final int capacity;
        private final int maxPendingPerConnection;
        private final LinkedHashSet<Connection> slotWaiters = new LinkedHashSet<>();
        private int usedSlots;
        private final BitSet waitingWorkers;
        private final BitSet stealableWorkers;
        private long nextReadyOrder;
        private boolean closed;

        private ChannelGroup(int workers, int capacity, int maxPendingPerConnection) {
            this.workers = new RequestChannel[workers];
            this.waitingWorkers = new BitSet(workers);
            this.stealableWorkers = new BitSet(workers);
            this.capacity = Math.max(1, capacity);
            this.maxPendingPerConnection = Math.max(1, maxPendingPerConnection);
        }

        int requestsCount() {
            // A steal moves all pending requests between workers in one critical section.
            lock.lock();
            try {
                int total = 0;
                for (RequestChannel worker : workers) {
                    total += worker.queued;
                }
                return total;
            } finally {
                lock.unlock();
            }
        }

        void close() {
            lock.lock();
            try {
                closed = true;
                slotWaiters.clear();
                for (RequestChannel worker : workers) {
                    worker.signal();
                }
            } finally {
                lock.unlock();
            }
        }

        private void reserveSlot(Connection connection) {
            usedSlots++;
            connection.slotReserved = true;
        }

        private void releaseReservedSlot(Connection connection) {
            if (connection.slotReserved) {
                connection.slotReserved = false;
                usedSlots--;
                grantWaitingSlot();
            }
        }

        private void releaseQueueSlot(Connection connection, boolean wasFull) {
            usedSlots--;
            if (wasFull && !closed && !connection.closed) {
                if (connection.waitingForLocalSlot) {
                    // An already buffered frame competes in arrival order with other waiters.
                    connection.waitingForLocalSlot = false;
                    slotWaiters.add(connection);
                } else {
                    // Resume socket reads without reserving a slot for a possibly idle connection.
                    scheduleResume(connection);
                }
            }
            grantWaitingSlot();
        }

        private void grantWaitingSlot() {
            while (!closed && usedSlots < capacity && !slotWaiters.isEmpty()) {
                Iterator<Connection> iterator = slotWaiters.iterator();
                Connection connection = iterator.next();
                iterator.remove();
                // Pre-reserve under the lock so newly arriving frames on other connections cannot
                // jump the queue before the woken EventLoop runs.
                reserveSlot(connection);
                if (scheduleResume(connection)) {
                    return;
                }
                connection.slotReserved = false;
                usedSlots--;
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
