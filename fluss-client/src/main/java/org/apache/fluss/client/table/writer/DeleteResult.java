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
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.protocol.ReturnMode;

import javax.annotation.Nullable;

import java.util.Objects;

/**
 * The result of deleting a record ({@link UpsertWriter#delete(InternalRow)}).
 *
 * @since 0.6
 */
@PublicEvolving
public class DeleteResult {

    private final @Nullable TableBucket bucket;
    private final long logEndOffset;
    private final @Nullable RowChange rowChange;

    /**
     * Creates a result with bucket and log end offset information.
     *
     * @param bucket the bucket this record was deleted from
     * @param logEndOffset the log end offset (LEO) after this delete, i.e., the offset of the next
     *     record to be written
     */
    public DeleteResult(@Nullable TableBucket bucket, long logEndOffset) {
        this(bucket, logEndOffset, null);
    }

    /**
     * Creates a result with an optional row change.
     *
     * @since 1.1
     */
    public DeleteResult(
            @Nullable TableBucket bucket, long logEndOffset, @Nullable RowChange rowChange) {
        this.bucket = bucket;
        this.logEndOffset = logEndOffset;
        this.rowChange = rowChange;
    }

    /**
     * Returns the mutation outcome, or null when using {@link ReturnMode#NONE}.
     *
     * @since 1.1
     */
    public @Nullable RowChange getRowChange() {
        return rowChange;
    }

    /**
     * Returns the bucket this record was deleted from.
     *
     * @return the bucket, or null if not available
     */
    @Nullable
    public TableBucket getBucket() {
        return bucket;
    }

    /**
     * Returns the log end offset (LEO) after this delete. This is the offset of the next record to
     * be written to the changelog, not the offset of this specific record.
     *
     * <p>Note: When multiple records are batched together, all records in the same batch will
     * receive the same log end offset.
     *
     * @return the log end offset, or -1 if not available
     */
    public long getLogEndOffset() {
        return logEndOffset;
    }

    /** Creates an empty result (for testing purposes). */
    public static DeleteResult empty() {
        return new DeleteResult(null, -1);
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        DeleteResult that = (DeleteResult) o;
        return logEndOffset == that.logEndOffset
                && Objects.equals(bucket, that.bucket)
                && Objects.equals(rowChange, that.rowChange);
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return Objects.hash(bucket, logEndOffset, rowChange);
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return "DeleteResult{"
                + "bucket="
                + bucket
                + ", logEndOffset="
                + logEndOffset
                + ", rowChange="
                + rowChange
                + '}';
    }
}
