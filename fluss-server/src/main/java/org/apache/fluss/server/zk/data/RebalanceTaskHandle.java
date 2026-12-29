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

package org.apache.fluss.server.zk.data;

import org.apache.fluss.cluster.rebalance.RebalanceStatus;
import org.apache.fluss.fs.FsPath;

import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A remote plan reference and the current task state stored together in ZooKeeper. */
public final class RebalanceTaskHandle {

    private final String rebalanceId;
    private final FsPath taskPath;
    private final RebalanceStatus status;
    private final boolean cancelRequested;
    private final String canceledBucketBitmap;
    private final long startedAtMs;
    private final long completedAtMs;

    /** Creates a handle for an immutable plan and its current rebalance state. */
    public RebalanceTaskHandle(
            String rebalanceId,
            FsPath taskPath,
            RebalanceStatus status,
            boolean cancelRequested,
            String canceledBucketBitmap,
            long startedAtMs,
            long completedAtMs) {
        this.rebalanceId = checkNotNull(rebalanceId, "rebalanceId");
        this.taskPath = checkNotNull(taskPath, "taskPath");
        this.status = checkNotNull(status, "status");
        this.cancelRequested = cancelRequested;
        this.canceledBucketBitmap = checkNotNull(canceledBucketBitmap, "canceledBucketBitmap");
        this.startedAtMs = startedAtMs;
        this.completedAtMs = completedAtMs;
    }

    /** Returns the rebalance identifier stored in both the handle and task file. */
    public String getRebalanceId() {
        return rebalanceId;
    }

    /** Returns the remote path of the immutable plan. */
    public FsPath getTaskPath() {
        return taskPath;
    }

    /** Returns the overall rebalance status. */
    public RebalanceStatus getStatus() {
        return status;
    }

    /** Returns whether cancellation has been requested. */
    public boolean isCancelRequested() {
        return cancelRequested;
    }

    /** Returns the Base64-encoded bitmap of explicitly canceled plan buckets. */
    public String getCanceledBucketBitmap() {
        return canceledBucketBitmap;
    }

    /** Returns when the task started, or -1 if unknown. */
    public long getStartedAtMs() {
        return startedAtMs;
    }

    /** Returns when the task reached a final status, or -1 if unknown or not yet final. */
    public long getCompletedAtMs() {
        return completedAtMs;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        RebalanceTaskHandle that = (RebalanceTaskHandle) o;
        return cancelRequested == that.cancelRequested
                && startedAtMs == that.startedAtMs
                && completedAtMs == that.completedAtMs
                && rebalanceId.equals(that.rebalanceId)
                && taskPath.equals(that.taskPath)
                && status == that.status
                && canceledBucketBitmap.equals(that.canceledBucketBitmap);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                rebalanceId,
                taskPath,
                status,
                cancelRequested,
                canceledBucketBitmap,
                startedAtMs,
                completedAtMs);
    }

    @Override
    public String toString() {
        return "RebalanceTaskHandle{"
                + "rebalanceId='"
                + rebalanceId
                + '\''
                + ", taskPath="
                + taskPath
                + ", status="
                + status
                + ", cancelRequested="
                + cancelRequested
                + ", startedAtMs="
                + startedAtMs
                + ", completedAtMs="
                + completedAtMs
                + ", canceledBucketBitmapLength="
                + canceledBucketBitmap.length()
                + '}';
    }
}
