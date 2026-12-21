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

package org.apache.fluss.server.utils;

import org.apache.fluss.utils.ExceptionUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.concurrent.GuardedBy;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.Queue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.locks.Lock;
import java.util.function.Consumer;

import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.concurrent.LockUtils.inLock;

/**
 * Dispatches notifications in state transition order. Enqueue while holding the state lock. The
 * worker takes the same lock to dequeue, then releases it before invoking any listener.
 */
public final class AsyncListenerRegistry<L> {
    private static final Logger LOG = LoggerFactory.getLogger(AsyncListenerRegistry.class);

    private final CopyOnWriteArrayList<L> listeners = new CopyOnWriteArrayList<>();
    private final Lock stateLock;

    @GuardedBy("stateLock")
    private final Queue<Runnable> pending = new ArrayDeque<>();

    @GuardedBy("stateLock")
    private boolean dispatching;

    /** Creates a registry for transitions serialized by the given lock. */
    public AsyncListenerRegistry(Lock stateLock) {
        this.stateLock = stateLock;
    }

    /** Registers the listener once for subsequent transitions. */
    public void register(L listener) {
        listeners.addIfAbsent(checkNotNull(listener));
    }

    /** Stops new notifications. Already queued callbacks may still run. */
    public void unregister(L listener) {
        listeners.remove(listener);
    }

    /** Returns whether there are subscribers to notify. */
    public boolean isEmpty() {
        return listeners.isEmpty();
    }

    /** Queues one notification for the listeners registered at this transition. */
    @GuardedBy("stateLock")
    public void enqueue(Consumer<L> notification) {
        if (listeners.isEmpty()) {
            return;
        }
        Iterator<L> recipients = listeners.iterator();
        pending.add(
                () -> {
                    while (recipients.hasNext()) {
                        L listener = recipients.next();
                        try {
                            notification.accept(listener);
                        } catch (Throwable failure) {
                            ExceptionUtils.rethrowIfFatalErrorOrOOM(failure);
                            LOG.warn("Failed to notify listener {}.", listener, failure);
                        }
                    }
                });
        if (!dispatching) {
            dispatching = true;
            ForkJoinPool.commonPool().execute(this::dispatch);
        }
    }

    private void dispatch() {
        Runnable next;
        while ((next = inLock(stateLock, this::poll)) != null) {
            next.run();
        }
    }

    @GuardedBy("stateLock")
    private Runnable poll() {
        Runnable next = pending.poll();
        if (next == null) {
            dispatching = false;
        }
        return next;
    }
}
