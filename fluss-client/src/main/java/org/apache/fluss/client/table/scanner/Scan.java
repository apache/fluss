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
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.TypedLogScanner;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.row.InternalRow;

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
     * Returns a scan with named equality fields. Values supplied to the range scanner follow this
     * order. Excluding partition columns, these fields must form a complete primary-key prefix
     * containing all bucket fields. Range scans require {@code table.kv.ordered-key.enabled=true}.
     */
    default Scan equalBy(List<String> columnNames) {
        throw new UnsupportedOperationException("Equality range configuration is not supported.");
    }

    /** Configures equality fields; see {@link #equalBy(List)}. */
    default Scan equalBy(String... columnNames) {
        return equalBy(Arrays.asList(columnNames));
    }

    /** Returns a scan whose range field immediately follows the equality primary-key prefix. */
    default Scan rangeBy(String columnName) {
        throw new UnsupportedOperationException("Range configuration is not supported.");
    }

    /**
     * Creates a bounded scan of one routed bucket using equality values and a single-field range.
     * Reads a fixed KV view opened on the server, without promising SQL output ordering. Input rows
     * may be reused after this method returns. Missing partitions produce an empty scanner.
     * Non-null filter configuration, log tables and unordered key formats are rejected.
     */
    default BatchScanner createBatchScanner(InternalRow equalityKey, ScanRange range) {
        throw new UnsupportedOperationException("Range scans are not supported.");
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
     * <p>For Primary Key Tables, this performs a full RocksDB-backed KV scan of the bucket and does
     * not require {@link #limit(int)}. For Log Tables, {@link #limit(int)} must be set.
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
     * partitions for partitioned tables. For Log Tables, {@link #limit(int)} must be set.
     */
    BatchScanner createBatchScanner() throws IOException;
}
