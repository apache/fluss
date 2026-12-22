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

package org.apache.fluss.client.table.writer;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.protocol.WriteStatus;

import javax.annotation.Nullable;

import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * The status and requested row images of a single mutation. An ignored mutation leaves the existing
 * row unchanged, so either requested image represents that row if present.
 *
 * @since 1.1
 */
@PublicEvolving
public final class RowChange {
    private static final RowChange INSERTED = new RowChange(WriteStatus.INSERTED, null, null);
    private static final RowChange UPDATED = new RowChange(WriteStatus.UPDATED, null, null);
    private static final RowChange DELETED = new RowChange(WriteStatus.DELETED, null, null);
    private static final RowChange IGNORED = new RowChange(WriteStatus.IGNORED, null, null);

    private final WriteStatus status;
    private final @Nullable InternalRow oldRow;
    private final @Nullable InternalRow newRow;

    /** Creates a change with a required status and optional before and after images. */
    public RowChange(
            WriteStatus status, @Nullable InternalRow oldRow, @Nullable InternalRow newRow) {
        this.status = checkNotNull(status, "status must not be null");
        this.oldRow = oldRow;
        this.newRow = newRow;
    }

    static RowChange of(
            WriteStatus status, @Nullable InternalRow oldRow, @Nullable InternalRow newRow) {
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
        return new RowChange(status, oldRow, newRow);
    }

    /** Returns the outcome of the mutation after merging. */
    public WriteStatus getStatus() {
        return status;
    }

    /** Returns the row before the mutation, or null if it did not exist or was not requested. */
    public @Nullable InternalRow getOldRow() {
        return oldRow;
    }

    /** Returns the row after the mutation, or null if it no longer exists or was not requested. */
    public @Nullable InternalRow getNewRow() {
        return newRow;
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof RowChange)) {
            return false;
        }
        RowChange that = (RowChange) other;
        return status == that.status
                && Objects.equals(oldRow, that.oldRow)
                && Objects.equals(newRow, that.newRow);
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return Objects.hash(status, oldRow, newRow);
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return "RowChange{status=" + status + ", oldRow=" + oldRow + ", newRow=" + newRow + '}';
    }
}
