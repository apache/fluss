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
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelInboundHandlerAdapter;
import org.apache.fluss.shaded.netty4.io.netty.handler.codec.CorruptedFrameException;
import org.apache.fluss.shaded.netty4.io.netty.handler.codec.TooLongFrameException;

import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayDeque;

/**
 * Admits complete inbound frames in wire order on a single connection's Netty EventLoop.
 *
 * <p>A complete frame may wait here before parsing. The connection owns the slot, including grants
 * made before the EventLoop wakes up. During dispatch, the EventLoop must return an unused slot
 * unless {@link #enqueue(RpcRequest)} transfers it to the FIFO.
 */
@NotThreadSafe
public abstract class ConnectionRequestAdmission extends ChannelInboundHandlerAdapter {
    private final RequestChannel.Connection connection;
    protected volatile ChannelHandlerContext ctx;
    private ArrayDeque<ByteBuf> bufferedFrames;
    private Throwable deferredFramingFailure;
    private boolean releaseSlotOnReturn;
    private boolean closed;

    /** Creates one connection initially assigned to the supplied worker. */
    protected ConnectionRequestAdmission(RequestChannel requestChannel) {
        this.connection =
                requestChannel.newConnection(() -> ctx.executor().execute(this::resumeReads));
    }

    /** Returns whether the protocol handles this frame without a worker. */
    protected abstract boolean bypassesRequestQueue(ByteBuf frame);

    /** Takes ownership of the frame and enqueues any worker request synchronously. */
    protected abstract void processFrame(ChannelHandlerContext ctx, ByteBuf frame);

    /** Handles a transport failure after any preceding valid frames have been dispatched. */
    protected abstract void handleFailure(ChannelHandlerContext ctx, Throwable cause);

    @Override
    public final void handlerAdded(ChannelHandlerContext ctx) {
        this.ctx = ctx;
    }

    @Override
    public final void handlerRemoved(ChannelHandlerContext ctx) {
        closeAdmission();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        closeAdmission();
        super.channelInactive(ctx);
    }

    @Override
    public final void channelRead(ChannelHandlerContext ctx, Object message) {
        ByteBuf frame = (ByteBuf) message;
        if (closed || deferredFramingFailure != null) {
            frame.release();
            return;
        }
        boolean wasEmpty = !hasBufferedFrames();
        if (wasEmpty && (bypassesRequestQueue(frame) || tryAcquireSlot())) {
            dispatch(ctx, frame);
            return;
        }
        if (bufferedFrames == null) {
            bufferedFrames = new ArrayDeque<>(1);
        }
        bufferedFrames.addLast(frame);
        if (wasEmpty) {
            ctx.channel().config().setAutoRead(false);
        }
    }

    /** Delivers a framing failure only after valid frames preceding the malformed suffix. */
    @Override
    public final void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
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
        handleFailure(ctx, cause);
    }

    /** Returns whether the connection FIFO took ownership of the request. */
    protected final boolean enqueue(RpcRequest request) {
        RequestChannel.EnqueueResult result = connection.enqueue(request);
        releaseSlotOnReturn = false;
        if (result == RequestChannel.EnqueueResult.CLOSED) {
            return false;
        }
        if (result == RequestChannel.EnqueueResult.CONNECTION_LIMIT_REACHED) {
            ctx.channel().config().setAutoRead(false);
        }
        return true;
    }

    /** Stops admission immediately, even when channelInactive is deferred. */
    protected final void closeAdmission() {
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
        releaseSlotOnReturn = connection.tryAcquireSlot();
        return releaseSlotOnReturn;
    }

    private void dispatch(ChannelHandlerContext ctx, ByteBuf frame) {
        try {
            processFrame(ctx, frame);
        } finally {
            if (releaseSlotOnReturn) {
                releaseSlotOnReturn = false;
                connection.releaseSlot();
            }
        }
    }

    private void resumeReads() {
        while (!closed && hasBufferedFrames()) {
            ByteBuf nextFrame = bufferedFrames.peekFirst();
            if (bypassesRequestQueue(nextFrame)) {
                // If auth state changed while buffered, return any slot reserved for this wakeup
                // before dispatching.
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
            closeAdmission();
            handleFailure(ctx, failure);
            return;
        }
        // Return any late reservation when no buffered frame remains to consume it.
        connection.releaseSlot();
        if (connection.hasLocalCapacity()) {
            ctx.channel().config().setAutoRead(true);
        }
    }

    private boolean hasBufferedFrames() {
        return bufferedFrames != null && !bufferedFrames.isEmpty();
    }
}
