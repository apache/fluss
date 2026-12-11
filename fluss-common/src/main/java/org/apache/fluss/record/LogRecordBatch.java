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

package org.apache.fluss.record;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;

import javax.annotation.Nullable;

import java.util.Iterator;
import java.util.Optional;

import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V0;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;

/**
 * A record batch is a container for {@link LogRecord LogRecords}.
 *
 * @since 0.1
 */
@PublicEvolving
public interface LogRecordBatch {
    /**
     * The base "magic" value used when no statistics are needed. When statistics collection is
     * enabled, V1 should be used instead.
     */
    byte CURRENT_LOG_MAGIC_VALUE = LOG_MAGIC_VALUE_V0;

    /**
     * Check whether the checksum of this batch is correct.
     *
     * @return true If so, false otherwise
     */
    boolean isValid();

    /**
     * Get the statistics of this record batch using the provided read context.
     *
     * <p>This method can deserialize statistics when the read context provides the necessary schema
     * information.
     *
     * @param context The read context that provides schema information
     * @return Optional containing the statistics if available and valid
     */
    Optional<LogRecordBatchStatistics> getStatistics(ReadContext context);

    /** Raise an exception if the checksum is not valid. */
    void ensureValid();

    /**
     * Get the checksum of this record batch, which covers the batch header as well as all of the
     * records.
     *
     * @return The 4-byte unsigned checksum represented as a long
     */
    long checksum();

    /**
     * Get the schema id of this record batch.
     *
     * @return The schema id
     */
    short schemaId();

    /**
     * Get the base log offset contained in this record batch.
     *
     * @return The base offset of this record batch (which may or may not be the offset of the first
     *     record as described above).
     */
    long baseLogOffset();

    /**
     * Get the last log offset in this record batch (inclusive). Just like {@link #baseLogOffset()},
     * the last offset always reflects the offset of the last record in the original batch.
     *
     * @return The offset of the last record in this batch
     */
    long lastLogOffset();

    /**
     * Get the log offset following this record batch (i.e. the last offset contained in this batch
     * plus one).
     *
     * @return the next consecutive offset following this batch
     */
    long nextLogOffset();

    /**
     * Get the record format version of this record batch (i.e its magic value).
     *
     * @return the magic byte
     */
    byte magic();

    /**
     * Get commit timestamp of this record batch. Commit timestamp means the timestamp when the
     * batch is appended to the log segment in server.
     *
     * @return the commit timestamp
     */
    long commitTimestamp();

    /**
     * Get writer id for this log record batch.
     *
     * @return writer id
     */
    long writerId();

    /** Does the batch have a valid writer id set. */
    default boolean hasWriterId() {
        return writerId() != NO_WRITER_ID;
    }

    /**
     * Get batch sequence number for this log record batch. it's used to protect the idempotence of
     * the written batches write by same writer.
     *
     * @return batch base sequence
     */
    int batchSequence();

    /**
     * Get leader epoch of this bucket for this log record batch.
     *
     * @return leader epoch
     */
    int leaderEpoch();

    /**
     * Get the size in bytes of this batch, including the size of the record and the batch overhead.
     *
     * @return The size in bytes of this batch
     */
    int sizeInBytes();

    /**
     * Get the count.
     *
     * @return The number of records in the batch.
     */
    int getRecordCount();

    /**
     * Returns the number of non-skipped records in this batch for the given log format.
     *
     * <p>For {@link LogFormat#ARROW} batches carrying a change-type vector, internal skipped
     * entries produced by log deduplication are excluded; for all other batches this equals {@link
     * #getRecordCount()}.
     */
    @Internal
    int validRecordCount(LogFormat logFormat);

    /**
     * Returns a closeable iterator of records for this batch which basically delays deserialization
     * of the record stream until the records are actually asked for using {@link Iterator#next()}.
     * Callers should ensure that the iterator is closed.
     *
     * @param context The context to read records from the record batch.
     * @return The closeable iterator of records in this batch
     * @see ReadContext
     */
    CloseableIterator<LogRecord> records(ReadContext context);

    /**
     * Loads the underlying Arrow batch directly.
     *
     * <p>This method is only supported for Arrow log batches.
     */
    default ArrowBatchData loadArrowBatch(ReadContext context) {
        throw new UnsupportedOperationException(
                "loadArrowBatch is only supported for ARROW log format.");
    }

    /** The read context of a {@link LogRecordBatch} to read records. */
    interface ReadContext {

        /** Gets the log format of the record batch. */
        LogFormat getLogFormat();

        /**
         * Get the row type of the schema id. The returned row type is projected if the record batch
         * is a projected {@link LogRecordBatch}.
         *
         * @param schemaId The schema id of the record batch.
         * @return The (maybe projected) row type of the record batch.
         */
        RowType getRowType(int schemaId);

        /**
         * Gets the plan to read {@link LogFormat#ARROW} record batches of the given schema id. The
         * plan decides which fields are loaded (projected if the record batch is a projected {@link
         * LogRecordBatch}, or if the reader only selects some fields) and how loaded rows map to
         * output rows. Client-side field selection does not change the serialized batch or its
         * checksum.
         *
         * <p><b>Lifecycle:</b> DO NOT close the returned plan because it is shared across multiple
         * batches. Each new batch load replaces the old buffers inside the same plan. To avoid
         * temporary buffer duplication (old and new buffers coexisting during the load), callers
         * should call {@link ArrowReadPlan#clear()} after finishing each batch to release old
         * buffers immediately before the next batch is loaded.
         *
         * @param schemaId The schema id of the record batch.
         * @return The read plan of the record batch.
         */
        ArrowReadPlan getArrowReadPlan(int schemaId);

        /**
         * Returns an output row mapping for {@link LogFormat#INDEXED} and {@link
         * LogFormat#COMPACTED} records. The mapping adapts the batch's schema to the fixed output
         * schema, including reordered or missing columns. Returns {@code null} if no remapping is
         * needed.
         *
         * <p>For {@link LogFormat#ARROW}, obtain the output mapping from {@link
         * ArrowReadPlan#createOutputRow()} on the plan returned by {@link #getArrowReadPlan(int)}.
         *
         * @param schemaId the current row schema id
         * @return a {@link ProjectedRow} describing the output projection, or {@code null} if none
         * @throws IllegalArgumentException if the log format is not INDEXED or COMPACTED
         */
        @Nullable
        ProjectedRow getOutputProjectedRow(int schemaId);
    }
}
