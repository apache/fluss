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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.utils.concurrent.FlussScheduler;
import org.apache.fluss.utils.concurrent.Scheduler;

/** The threads of a tablet server that maintain the deletion vectors of its leaders. */
@Internal
public final class DeletionVectorSchedulers implements AutoCloseable {

    private static final int APPLY_THREADS = 4;
    // more than the others, since loads mostly wait for small remote reads
    private static final int LOAD_THREADS = 16;
    private static final int CHECKPOINT_THREADS = 2;

    // acks wait for its tasks, so nothing else runs here
    final Scheduler applyScheduler;
    final Scheduler loadScheduler;
    // apart from the loads, which a long rebuild or checkpoint must not hold up
    final Scheduler rebuildScheduler;
    final Scheduler checkpointScheduler;

    public DeletionVectorSchedulers(int maxConcurrentRebuilds) {
        this(
                new FlussScheduler(APPLY_THREADS, true, "deletion-vectors-"),
                new FlussScheduler(LOAD_THREADS, true, "position-index-loads-"),
                new FlussScheduler(maxConcurrentRebuilds, true, "pending-deletes-rebuilds-"),
                new FlussScheduler(CHECKPOINT_THREADS, true, "position-index-checkpoints-"));
    }

    @VisibleForTesting
    DeletionVectorSchedulers(
            Scheduler applyScheduler,
            Scheduler loadScheduler,
            Scheduler rebuildScheduler,
            Scheduler checkpointScheduler) {
        this.applyScheduler = applyScheduler;
        this.loadScheduler = loadScheduler;
        this.rebuildScheduler = rebuildScheduler;
        this.checkpointScheduler = checkpointScheduler;
        applyScheduler.startup();
        loadScheduler.startup();
        rebuildScheduler.startup();
        checkpointScheduler.startup();
    }

    /** Waits for the running tasks. */
    @Override
    public void close() throws InterruptedException {
        applyScheduler.shutdown();
        loadScheduler.shutdown();
        rebuildScheduler.shutdown();
        checkpointScheduler.shutdown();
    }
}
