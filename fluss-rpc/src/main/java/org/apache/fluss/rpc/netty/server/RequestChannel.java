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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.shaded.netty4.io.netty.channel.Channel;

import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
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
 * <p>Workers share a {@link ChannelGroup} for backpressure. Each worker locks its own ready queue,
 * running connection and owned FIFOs. Steals take both locks in worker index order. The group pause
 * lock and changes to auto-read are handled outside worker locks.
 *
 * <ul>
 *   <li>Each TCP {@link Connection} has its own FIFO and at most one synchronous request in flight
 *       ({@code running == connection}), preserving per-connection ordering without pinning a
 *       connection to one worker.
 *   <li>Idle workers poll their own {@code ready} queue first and otherwise prefer the oldest
 *       observed eligible ready connection ({@code readyOrder}) when stealing from another worker,
 *       transferring {@code connection.owner} without moving the Netty EventLoop.
 *   <li>Group and connection thresholds pause socket reads without rejecting decoded frames.
 * </ul>
 */
@ThreadSafe
public class RequestChannel {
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
            checkState(connection != null, "No request is currently running.");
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

    /** Creates a request FIFO bound to the channel for the lifetime of the connection. */
    @Internal
    public Connection newConnection(Channel channel) {
        return new Connection(this, channel);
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
        boolean becameLocallyReadable;
        int remaining;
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
            becameLocallyReadable = connection.pendingCount == group.maxPendingPerConnection;
            request = connection.pending.removeFirst();
            connection.pendingCount = connection.pending.size();
            queued--;
            remaining = group.queued.decrementAndGet();
            updateStealableState();
        } finally {
            if (second != first) {
                second.lock.unlock();
            }
            first.lock.unlock();
        }
        if (remaining < group.capacity && (remaining == group.capacity - 1 || group.hasPaused)) {
            group.resumePaused();
        }
        if (becameLocallyReadable
                && !connection.closed
                && !group.closed
                && !connection.groupPaused) {
            group.scheduleResume(connection);
        }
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

    /** The FIFO and current worker assignment for one TCP connection. */
    @Internal
    public static final class Connection {
        private final ChannelGroup group;
        private final ArrayDeque<RpcRequest> pending = new ArrayDeque<>(1);
        private final Channel channel;
        private volatile RequestChannel owner;
        private volatile int pendingCount;
        private long readyOrder;
        private volatile boolean groupPaused;
        private volatile boolean closed;

        Connection(RequestChannel owner, Channel channel) {
            this.group = owner.group;
            this.owner = owner;
            this.channel = channel;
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

        /**
         * Enqueues a decoded request and pauses reads if needed. Must be called from the channel's
         * EventLoop so that a queued resume cannot run before the pause.
         *
         * @return true if the queue took ownership, or false if the connection or group is closed
         */
        public boolean enqueue(RpcRequest request) {
            RequestChannel current = lockOwner();
            int localSize;
            int total;
            boolean wake;
            try {
                if (closed || group.closed) {
                    return false;
                }
                pending.addLast(request);
                localSize = pending.size();
                pendingCount = localSize;
                current.queued++;
                total = group.queued.incrementAndGet();
                wake = localSize == 1 && current.running != this && current.makeReady(this);
            } finally {
                current.lock.unlock();
            }
            if (wake) {
                group.wakeOneIdleWorker();
            }
            if (!groupPaused && total >= group.capacity) {
                group.pauseIfFull(this);
            }
            if (localSize >= group.maxPendingPerConnection || groupPaused) {
                pauseReads();
            }
            return true;
        }

        private void pauseReads() {
            try {
                if (channel.config().isAutoRead()) {
                    channel.config().setAutoRead(false);
                }
            } catch (RuntimeException failure) {
                // Throwing here would let the caller release a buffer already owned by the worker.
                channel.pipeline().fireExceptionCaught(failure);
            }
        }

        /** Returns whether both the group and this FIFO permit socket reads. */
        boolean canResumeReads() {
            return !closed
                    && !group.closed
                    && !groupPaused
                    && pendingCount < group.maxPendingPerConnection;
        }

        /** Stops new requests while leaving accepted requests for workers to drain. */
        public void close() {
            group.pauseLock.lock();
            try {
                closed = true;
                group.pausedConnections.remove(this);
                groupPaused = false;
                group.hasPaused = !group.pausedConnections.isEmpty();
            } finally {
                group.pauseLock.unlock();
            }
        }
    }

    static final class ChannelGroup {
        @VisibleForTesting final ReentrantLock pauseLock = new ReentrantLock();
        final RequestChannel[] workers;
        private final int capacity;
        private final int maxPendingPerConnection;
        private final AtomicInteger queued = new AtomicInteger();
        private final LinkedHashSet<Connection> pausedConnections = new LinkedHashSet<>();
        private volatile boolean hasPaused;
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
            return queued.get();
        }

        void close() {
            pauseLock.lock();
            try {
                closed = true;
                for (Connection connection : pausedConnections) {
                    connection.groupPaused = false;
                }
                pausedConnections.clear();
                hasPaused = false;
            } finally {
                pauseLock.unlock();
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

        private void pauseIfFull(Connection connection) {
            pauseLock.lock();
            try {
                if (closed || connection.closed || connection.groupPaused) {
                    return;
                }
                if (queued.get() >= capacity) {
                    connection.groupPaused = true;
                    pausedConnections.add(connection);
                    hasPaused = true;
                }
            } finally {
                pauseLock.unlock();
            }
        }

        /** Each dequeue below capacity grants a wakeup even if the queue has since refilled. */
        private void resumePaused() {
            Connection first = null;
            List<Connection> all = null;
            pauseLock.lock();
            try {
                if (closed || pausedConnections.isEmpty()) {
                    return;
                }
                if (queued.get() != 0 || pausedConnections.size() == 1) {
                    Iterator<Connection> iterator = pausedConnections.iterator();
                    first = iterator.next();
                    iterator.remove();
                    first.groupPaused = false;
                    hasPaused = !pausedConnections.isEmpty();
                } else {
                    all = new ArrayList<>(pausedConnections);
                    for (Connection connection : all) {
                        connection.groupPaused = false;
                    }
                    pausedConnections.clear();
                    hasPaused = false;
                }
            } finally {
                pauseLock.unlock();
            }
            if (first != null) {
                scheduleResume(first);
            } else {
                for (Connection connection : all) {
                    scheduleResume(connection);
                }
            }
        }

        private void scheduleResume(Connection connection) {
            Channel channel = connection.channel;
            try {
                // A new frame may have triggered another pause before this task runs.
                channel.eventLoop()
                        .execute(
                                () -> {
                                    if (connection.canResumeReads() && channel.isActive()) {
                                        channel.config().setAutoRead(true);
                                    }
                                });
            } catch (RejectedExecutionException ignored) {
                connection.close();
            }
        }
    }
}
