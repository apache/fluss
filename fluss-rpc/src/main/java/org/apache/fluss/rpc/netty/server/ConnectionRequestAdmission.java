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

import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelHandlerContext;
import org.apache.fluss.shaded.netty4.io.netty.handler.codec.CorruptedFrameException;
import org.apache.fluss.shaded.netty4.io.netty.handler.codec.TooLongFrameException;

import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayDeque;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

/**
 * Admits complete inbound frames in wire order on a single connection's Netty EventLoop.
 *
 * <p>When a queue slot is unavailable, frames are buffered in {@code bufferedFrames} and {@code
 * autoRead} is disabled until the queue drains. {@code hasReservedSlot} tracks the EventLoop-side
 * reservation for the frame currently being dispatched: {@link #enqueue(RpcRequest)} transfers it
 * into the connection FIFO, while any path that returns without enqueuing (parse failure, inactive
 * channel, or uncaught exception) returns the unused slot in {@code dispatch}'s {@code finally}.
 */
@NotThreadSafe
public final class ConnectionRequestAdmission {
    private final RequestChannel.Connection connection;
    private final Predicate<ByteBuf> bypassesQueue;
    private final BiConsumer<ChannelHandlerContext, ByteBuf> frameHandler;
    private final BiConsumer<ChannelHandlerContext, Throwable> failureHandler;
    private final Runnable resumeTask = this::resumeReads;
    private ChannelHandlerContext ctx;
    private ArrayDeque<ByteBuf> bufferedFrames;
    private Throwable deferredFramingFailure;
    private boolean hasReservedSlot;
    private boolean closed;

    /** The frame handler takes ownership of each dispatched frame and enqueues synchronously. */
    public ConnectionRequestAdmission(
            RequestChannel requestChannel,
            Predicate<ByteBuf> bypassesQueue,
            BiConsumer<ChannelHandlerContext, ByteBuf> frameHandler,
            BiConsumer<ChannelHandlerContext, Throwable> failureHandler) {
        this.connection = requestChannel.newConnection(() -> ctx.executor().execute(resumeTask));
        this.bypassesQueue = bypassesQueue;
        this.frameHandler = frameHandler;
        this.failureHandler = failureHandler;
    }

    /** Binds read resumption to the protocol handler's executor. */
    public void bind(ChannelHandlerContext ctx) {
        this.ctx = ctx;
    }

    /** Takes ownership of a complete frame, buffering it if an earlier frame is waiting. */
    public void onFrame(ChannelHandlerContext ctx, ByteBuf frame) {
        if (this.ctx == null) {
            bind(ctx);
        }
        if (closed || deferredFramingFailure != null) {
            frame.release();
            return;
        }
        if (!hasBufferedFrames() && (bypassesQueue.test(frame) || tryAcquireSlot())) {
            dispatch(ctx, frame);
            return;
        }
        if (bufferedFrames == null) {
            bufferedFrames = new ArrayDeque<>(1);
        }
        bufferedFrames.addLast(frame);
        ctx.channel().config().setAutoRead(false);
    }

    /** Delivers a framing failure only after valid frames preceding the malformed suffix. */
    public void onException(ChannelHandlerContext ctx, Throwable cause) {
        if (hasBufferedFrames()
                && (cause instanceof CorruptedFrameException
                        || cause instanceof TooLongFrameException)) {
            // A single socket read can decode valid frames followed by a malformed or oversized
            // trailing frame; defer delivery so the buffered valid prefix drains in order first.
            if (deferredFramingFailure == null) {
                deferredFramingFailure = cause;
            }
            return;
        }
        failureHandler.accept(ctx, cause);
    }

    /** Returns whether the connection FIFO took ownership of the request. */
    public boolean enqueue(RpcRequest request) {
        RequestChannel.EnqueueResult result = connection.enqueue(request);
        hasReservedSlot = false;
        if (result == RequestChannel.EnqueueResult.CLOSED) {
            return false;
        }
        if (result == RequestChannel.EnqueueResult.CONNECTION_LIMIT_REACHED) {
            ctx.channel().config().setAutoRead(false);
        }
        return true;
    }

    /** Stops admission immediately, even when channelInactive is deferred. */
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        connection.close();
        while (hasBufferedFrames()) {
            bufferedFrames.removeFirst().release();
        }
        deferredFramingFailure = null;
    }

    private boolean tryAcquireSlot() {
        hasReservedSlot = connection.tryAcquireSlot();
        return hasReservedSlot;
    }

    private void dispatch(ChannelHandlerContext ctx, ByteBuf frame) {
        try {
            frameHandler.accept(ctx, frame);
        } finally {
            if (hasReservedSlot) {
                hasReservedSlot = false;
                connection.releaseSlot();
            }
        }
    }

    private void resumeReads() {
        while (!closed && hasBufferedFrames()) {
            ByteBuf nextFrame = bufferedFrames.peekFirst();
            if (bypassesQueue.test(nextFrame)) {
                // grantWaitingSlot() may have pre-reserved a slot for this wakeup; if auth state
                // changed while buffered, return that slot to the next waiter before dispatching.
                connection.releaseSlot();
                dispatch(ctx, bufferedFrames.removeFirst());
                continue;
            }
            if (!tryAcquireSlot()) {
                return;
            }
            dispatch(ctx, bufferedFrames.removeFirst());
        }
        if (closed) {
            return;
        }
        if (deferredFramingFailure != null) {
            Throwable failure = deferredFramingFailure;
            close();
            failureHandler.accept(ctx, failure);
        } else if (connection.hasLocalCapacity()) {
            ctx.channel().config().setAutoRead(true);
        }
    }

    private boolean hasBufferedFrames() {
        return bufferedFrames != null && !bufferedFrames.isEmpty();
    }
}
