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

package org.apache.fluss.client.write;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.rpc.protocol.WriteStatus;

import javax.annotation.Nullable;

/**
 * A single acknowledged mutation and its optional plain-layout row images. The sender transfers
 * ownership of the arrays to this result. The decoder must treat them as read-only.
 */
@Internal
public final class WriteRowResult {
    private static final WriteRowResult INSERTED =
            new WriteRowResult(WriteStatus.INSERTED, null, null);
    private static final WriteRowResult UPDATED =
            new WriteRowResult(WriteStatus.UPDATED, null, null);
    private static final WriteRowResult DELETED =
            new WriteRowResult(WriteStatus.DELETED, null, null);
    private static final WriteRowResult IGNORED =
            new WriteRowResult(WriteStatus.IGNORED, null, null);

    private final WriteStatus status;
    private final @Nullable byte[] oldRow;
    private final @Nullable byte[] newRow;

    private WriteRowResult(WriteStatus status, @Nullable byte[] oldRow, @Nullable byte[] newRow) {
        this.status = status;
        this.oldRow = oldRow;
        this.newRow = newRow;
    }

    static WriteRowResult of(WriteStatus status, @Nullable byte[] oldRow, @Nullable byte[] newRow) {
        if (oldRow == null && newRow == null) {
            switch (status) {
                case INSERTED:
                    return INSERTED;
                case UPDATED:
                    return UPDATED;
                case DELETED:
                    return DELETED;
                case IGNORED:
                    return IGNORED;
                default:
                    throw new IllegalArgumentException("Unknown write status: " + status);
            }
        }
        return new WriteRowResult(status, oldRow, newRow);
    }

    /** Returns the mutation outcome. */
    public WriteStatus getStatus() {
        return status;
    }

    /** Returns the pre-mutation image, if available. */
    public @Nullable byte[] getOldRow() {
        return oldRow;
    }

    /** Returns the post-mutation image, if available. */
    public @Nullable byte[] getNewRow() {
        return newRow;
    }
}
