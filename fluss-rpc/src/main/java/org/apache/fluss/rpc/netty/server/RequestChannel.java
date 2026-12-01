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

import org.apache.fluss.shaded.netty4.io.netty.channel.Channel;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.concurrent.ThreadSafe;

import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A queue channel that can receive requests and send responses.
 *
 * <p>Uses an unbounded LinkedBlockingQueue to ensure that putRequest() never blocks, preventing
 * EventLoop threads from being blocked. Backpressure is applied at the TCP level by pausing channel
 * reads when the queue size exceeds the backpressure threshold.
 *
 * <p>Each RequestChannel instance manages its own associated Netty channels (those hashed to this
 * RequestChannel) and independently controls their backpressure state. This design encapsulates all
 * backpressure logic within the RequestChannel, eliminating the need for global state management.
 */
@ThreadSafe
public class RequestChannel {
    private static final Logger LOG = LoggerFactory.getLogger(RequestChannel.class);

    /** Unbounded blocking queue to hold incoming requests. Never blocks on put. */
    protected final BlockingQueue<RpcRequest> requestQueue;

    /**
     * The threshold at which backpressure should be applied (pausing channel reads). When queue
     * size exceeds this value, channels should be paused to prevent memory exhaustion.
     */
    private final int backpressureThreshold;

    /**
     * The threshold at which to resume paused channels. Set to 50% of backpressureThreshold to
     * provide hysteresis and avoid thrashing.
     */
    private final int resumeThreshold;

    /**
     * All Netty channels that are hashed to this RequestChannel. Channels are registered when they
     * become active and unregistered when they become inactive.
     *
     * <p>When backpressure is applied, ALL channels in this set are paused simultaneously. When
     * backpressure is released, ALL channels are resumed simultaneously.
     */
    private final Set<Channel> associatedChannels = ConcurrentHashMap.newKeySet();

    /**
     * Indicates whether backpressure is currently active. When true, all associated channels have
     * been paused (setAutoRead(false)). When false, all channels are running normally.
     *
     * <p>Volatile ensures visibility for fast-path reads (outside the lock). All modifications are
     * protected by backpressureLock, so atomicity is guaranteed by the lock, not by atomic
     * operations.
     */
    private volatile boolean isBackpressureActive = false;

    /**
     * Lock to protect backpressure state transitions and task submissions. This lock ensures that:
     * 1. State checks and task submissions are atomic (preventing permanent channel blocking) 2.
     * Pause and resume operations are mutually exclusive
     *
     * <p>Channel registration does not take this lock: it adds the channel to {@link
     * #associatedChannels} before reading the volatile {@link #isBackpressureActive} flag, so a
     * concurrent pause either sees the new channel in the set and pauses it, or the registration
     * observes the active flag and leaves the channel paused. Read-state changes run on the
     * channel's event loop, so a pause task submitted after registration cannot be overtaken by it.
     *
     * <p>The lock eliminates the need for CAS operations - simple boolean checks and assignments
     * under the lock are sufficient for correctness.
     */
    private final ReentrantLock backpressureLock = new ReentrantLock();

    public RequestChannel(int backpressureThreshold) {
        this.requestQueue = new LinkedBlockingQueue<>();
        this.backpressureThreshold = Math.max(1, backpressureThreshold);
        this.resumeThreshold = this.backpressureThreshold / 2;
    }

    /**
     * Send a request to be handled. Since this uses an unbounded queue, this method never blocks,
     * ensuring EventLoop threads are never blocked by queue operations.
     *
     * <p>After adding the request, automatically checks if backpressure should be applied. If the
     * queue size exceeds the backpressure threshold, ALL channels associated with this
     * RequestChannel will be paused to prevent further memory growth.
     *
     * <p>The common path uses lock-free state and queue-size reads. The lock is acquired only when
     * a backpressure transition may be required.
     */
    public void putRequest(RpcRequest request) {
        requestQueue.add(request);
        reconcileBackpressure();
    }

    /**
     * Sends a shutdown request to the channel. This can allow request processor gracefully
     * shutdown.
     */
    public void putShutdownRequest() {
        putRequest(ShutdownRequest.INSTANCE);
    }

    /**
     * Get the next request, waiting up to the specified timeout if the queue is empty. After
     * successfully polling a request, attempts to resume paused channels if the queue size has
     * dropped below the resume threshold.
     *
     * @return the head of this queue, or null if the specified waiting time elapses before an
     *     element is available.
     */
    public RpcRequest pollRequest(long timeoutMs) {
        try {
            RpcRequest request = requestQueue.poll(timeoutMs, TimeUnit.MILLISECONDS);
            if (request != null) {
                reconcileBackpressure();
            }
            return request;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /** Get the number of requests in the queue. */
    public int requestsCount() {
        return requestQueue.size();
    }

    /**
     * Registers a Netty channel as being associated with this RequestChannel. This is called when a
     * channel becomes active and is hashed to this RequestChannel.
     *
     * <p>The channel's reads are aligned with the current backpressure state: registered while
     * backpressure is inactive, reads are enabled; registered while backpressure is active, the
     * channel joins the paused set and is released by the next resume transition once the queue
     * drains below the resume threshold. Server channels start with reads disabled (see {@code
     * ServerChannelInitializer}), so this is the single point that grants reads.
     *
     * @param channel the channel to register
     */
    public void registerChannel(Channel channel) {
        associatedChannels.add(channel);
        if (channel.isActive()) {
            channel.config().setAutoRead(!isBackpressureActive);
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "Registered channel {} to RequestChannel (backpressure threshold: {}, associated channels: {}, backpressure active: {})",
                    channel.remoteAddress(),
                    backpressureThreshold,
                    associatedChannels.size(),
                    isBackpressureActive);
        }
    }

    /**
     * Unregisters a Netty channel from this RequestChannel. This is called when a channel becomes
     * inactive.
     *
     * @param channel the channel to unregister
     */
    public void unregisterChannel(Channel channel) {
        associatedChannels.remove(channel);
        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "Unregistered channel {} from RequestChannel (associated channels: {}, backpressure active: {})",
                    channel.remoteAddress(),
                    associatedChannels.size(),
                    isBackpressureActive);
        }
    }

    /** Reconciles the backpressure state with the current queue size. */
    private void reconcileBackpressure() {
        int queueSize = requestQueue.size();
        boolean backpressureActive = isBackpressureActive;
        if (backpressureActive ? queueSize > resumeThreshold : queueSize < backpressureThreshold) {
            return;
        }

        backpressureLock.lock();
        try {
            while (true) {
                queueSize = requestQueue.size();
                if (isBackpressureActive) {
                    if (queueSize > resumeThreshold) {
                        return;
                    }
                    isBackpressureActive = false;
                    resumeAllChannels(queueSize);
                } else {
                    if (queueSize < backpressureThreshold) {
                        return;
                    }
                    isBackpressureActive = true;
                    pauseAllChannels(queueSize);
                }
            }
        } finally {
            backpressureLock.unlock();
        }
    }

    private void pauseAllChannels(int queueSize) {
        for (Channel channel : associatedChannels) {
            if (channel.isActive()) {
                // Submit to the channel's EventLoop to ensure thread safety
                executeOnEventLoop(
                        channel,
                        () -> {
                            if (channel.isActive() && channel.config().isAutoRead()) {
                                channel.config().setAutoRead(false);
                                LOG.warn(
                                        "Queue size ({}) reached backpressure threshold ({}), paused channel: {}",
                                        queueSize,
                                        backpressureThreshold,
                                        channel.remoteAddress());
                            }
                        });
            }
        }
    }

    private void resumeAllChannels(int queueSize) {
        for (Channel channel : associatedChannels) {
            if (channel.isActive()) {
                // Submit resume task to the channel's EventLoop to ensure thread safety
                executeOnEventLoop(
                        channel,
                        () -> {
                            if (channel.isActive() && !channel.config().isAutoRead()) {
                                channel.config().setAutoRead(true);
                                LOG.info(
                                        "Queue size ({}) reached resume threshold ({}), resumed channel: {}",
                                        queueSize,
                                        resumeThreshold,
                                        channel.remoteAddress());
                            }
                        });
            }
        }
    }

    /**
     * Executes the task on the channel's EventLoop. The EventLoop may already be shutting down
     * (e.g. during server shutdown) even though the channel was still active when checked; in that
     * case the task is skipped, because the channel is about to be closed anyway. Letting the
     * rejection propagate would kill the calling request processor thread, and its shutdown future
     * would never complete.
     *
     * <p>A skipped task leaves {@link #isBackpressureActive} out of sync with the channel's actual
     * auto-read state. This is harmless, as the channel is closed together with its EventLoop.
     */
    private static void executeOnEventLoop(Channel channel, Runnable task) {
        try {
            channel.eventLoop().execute(task);
        } catch (RejectedExecutionException e) {
            LOG.debug(
                    "Skip backpressure task for channel {} because its event loop is shutting down.",
                    channel.remoteAddress(),
                    e);
        }
    }
}
