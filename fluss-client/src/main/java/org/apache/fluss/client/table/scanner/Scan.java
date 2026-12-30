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

package org.apache.fluss.client.table.scanner;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.client.table.ReadDirection;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.TypedLogScanner;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

/**
 * Used to configure and create a scanner to scan data for a table.
 *
 * <p>{@link Scan} objects are immutable and can be shared between threads. Refinement methods, like
 * {@link #project} and {@link #limit(int)}, create new Scan instances.
 *
 * @since 0.6
 */
@PublicEvolving
public interface Scan {

    /**
     * Returns a new configuration with the given index traversal direction. Repeated calls replace
     * the direction. Requires an ordered-key table; validation happens when the reader is created.
     * Ordered reads default to {@link ReadDirection#FORWARD}.
     *
     * <p>Direction applies to the whole physical index key, including fields after the range
     * column. The order covers all batches and buckets in the scan. Equal physical keys across
     * partitions have unspecified relative order. Log and snapshot-ID scanners do not support
     * explicit direction.
     *
     * @param direction the index traversal direction
     */
    default Scan direction(ReadDirection direction) {
        throw new UnsupportedOperationException("Read direction is not supported.");
    }

    /**
     * Returns a new scan with the given equality conditions for an index range scan. Values follow
     * the order of the column names. Repeated calls replace the entire equality condition set. The
     * column names and values are copied before this method returns.
     *
     * <p>Currently, batch range scans require both this configuration and {@link #range}, an
     * order-preserving key format and a routable primary-key index path.
     */
    default Scan equalTo(List<String> columnNames, InternalRow values) {
        throw new UnsupportedOperationException("Equality range configuration is not supported.");
    }

    /**
     * Returns a new scan with a range on the given table column. Repeated calls replace the range
     * column and bounds. Endpoint values are copied before this method returns.
     *
     * <p>Currently, excluding partition columns, equality conditions must identify a physical
     * primary-key prefix containing all bucket fields. All partition fields require equality
     * values, and the range column must immediately follow the physical prefix. Batch range scans
     * require {@code table.kv.ordered-key.enabled=true}. Log and snapshot scanners do not support
     * index range conditions.
     *
     * <p>Each finite endpoint must contain exactly one non-null field of the range column's
     * internal type. Reversed bounds are invalid. The scanner holds a fixed KV view across batches.
     * Results follow index key order across batches. A configured limit selects the first rows in
     * the chosen direction.
     */
    default Scan range(String columnName, Range<? extends InternalRow> bounds) {
        throw new UnsupportedOperationException("Range configuration is not supported.");
    }

    /**
     * Returns a new scan from this that will read the given data columns.
     *
     * @param projectedColumns the selected column indexes
     */
    Scan project(@Nullable int[] projectedColumns);

    /**
     * Returns a new scan from this that will read the given data columns.
     *
     * <p>Java log scans also accept {@code column:field} to select a top-level field of a VARIANT
     * column and {@code column:field::TYPE} for a lenient scalar cast. Missing fields and failed
     * casts yield SQL NULL. Raw projections preserve JSON null as a Variant value. Literal table
     * column names take precedence over this syntax. The field segment must be non-empty and cannot
     * contain {@code .}, {@code [} or {@code ]}, which are reserved for future nested paths; {@code
     * ::} is reserved for the cast suffix.
     *
     * @param projectedColumnNames the selected column names or Variant field expressions
     */
    Scan project(List<String> projectedColumnNames);

    /**
     * Returns a scan with the column names or Variant field expressions described by {@link
     * #project(List)}.
     */
    default Scan project(String... projectedColumnNames) {
        return project(Arrays.asList(projectedColumnNames));
    }

    /**
     * Returns a new Java row-based log scan with explicit column and Variant field selections.
     * Unlike string expressions, these selections remain unambiguous when similarly named columns
     * are added. Returned fields retain the requested order and duplicates.
     *
     * @param projections the complete column or top-level Variant field selections
     * @throws UnsupportedOperationException if this implementation does not support explicit
     *     selections
     */
    default Scan projectFields(ScanProjection... projections) {
        throw new UnsupportedOperationException("Explicit scan projections are not supported.");
    }

    /**
     * Returns a new scan from this that will read the given limited row number.
     *
     * @param rowNumber the limited row number to read
     */
    Scan limit(int rowNumber);

    /**
     * Returns a new scan from this that will apply the given predicate filter.
     *
     * <p>Note: the filter currently only supports record batch level filtering for log scanners,
     * not row level filtering. The computing engine still needs to perform secondary filtering on
     * the results. Batch scanners do not support filter pushdown.
     *
     * @param predicate the predicate to apply for record batch level filtering
     */
    Scan filter(@Nullable Predicate predicate);

    /**
     * Creates a {@link LogScanner} to continuously read log data for this scan.
     *
     * <p>Note: this API doesn't support pre-configured with {@link #limit(int)}.
     */
    LogScanner createLogScanner();

    /** Creates a continuous log scanner with the specified read visibility. */
    LogScanner createLogScanner(ReadMode readMode);

    /**
     * Creates a {@link TypedLogScanner} to continuously read log data as POJOs of the given class.
     *
     * <p>Note: this API doesn't support pre-configured with {@link #limit(int)}.
     */
    <T> TypedLogScanner<T> createTypedLogScanner(Class<T> pojoClass);

    /**
     * Creates a {@link BatchScanner} to read current data in the given table bucket.
     *
     * <p>For Primary Key Tables, this reads the RocksDB-backed KV data in the bucket, applying any
     * configured index range conditions, and does not require {@link #limit(int)}. For Log Tables,
     * {@link #limit(int)} must be set.
     */
    BatchScanner createBatchScanner(TableBucket tableBucket);

    /**
     * Creates a {@link BatchScanner} to read given snapshot data in the given table bucket for this
     * scan.
     *
     * <p>Note: this API doesn't support pre-configured with {@link #project} and {@link
     * #limit(int)} and only support for Primary Key Tables.
     */
    BatchScanner createBatchScanner(TableBucket tableBucket, long snapshotId);

    /**
     * Creates a {@link BatchScanner} that scans across all buckets of the table, expanding all
     * partitions for partitioned tables. Configured index range conditions prune the buckets
     * accessed and constrain the returned rows. For Log Tables, {@link #limit(int)} must be set.
     */
    BatchScanner createBatchScanner() throws IOException;
}
