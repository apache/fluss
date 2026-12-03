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

package org.apache.fluss.client.lookup;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.metadata.TableBucket;

import java.util.Arrays;
import java.util.List;

/**
 * Used to configure and create a {@link Lookuper} to lookup rows of a primary key table. The built
 * lookuper can lookup by the full primary key, or by a primary key prefix or secondary index when
 * configured via {@link #lookupBy}.
 *
 * <p>{@link Lookup} objects are immutable and can be shared between threads. Refinement methods,
 * like {@link #lookupBy}, create new {@code Lookup} instances.
 *
 * <p>Examples
 *
 * <p>Example 1: Primary Key Lookuper using an InternalRow key. Given a table with primary key
 * column [k STRING]:
 *
 * <pre>{@code
 * Lookuper lookuper = table.newLookup().createLookuper();
 * CompletableFuture<LookupResult> resultFuture = lookuper.lookup(GenericRow.of("key1"));
 * resultFuture.get().getRowList().forEach(System.out::println);
 * }</pre>
 *
 * <p>Example 2: Prefix Key Lookuper using an InternalRow key. Given a table with primary key
 * columns [a INT, b STRING, c BIGINT] and bucket key [a, b]:
 *
 * <pre>{@code
 * Lookuper lookuper = table.newLookup().lookupBy("a", "b").createLookuper();
 * CompletableFuture<LookupResult> resultFuture = lookuper.lookup(GenericRow.of(1, "b1"));
 * resultFuture.get().getRowList().forEach(System.out::println);
 * }</pre>
 *
 * <p>Example 3: Using a POJO key (conversion handled internally):
 *
 * <pre>{@code
 * TypedLookuper<MyKeyPojo> lookuper = table.newLookup().createTypedLookuper(MyKeyPojo.class);
 * LookupResult result = lookuper.lookup(new MyKeyPojo(...)).get();
 * }</pre>
 *
 * @since 0.6
 */
@PublicEvolving
public interface Lookup {

    /**
     * Returns a new Lookup instance with the given lookup columns. By default, the lookup columns
     * are the primary key columns of the table. A primary key prefix takes precedence over a
     * secondary index. For the full primary key, omit {@code lookupBy}.
     *
     * <p>For prefix key lookup, the table must define a bucket key that is a prefix of the primary
     * key. The lookup columns must be the bucket key, optionally followed by the next primary key
     * columns, but not the whole primary key. For example, with the primary key [a, b, c, d] and
     * the bucket key [a], the lookup columns can be [a], [a, b] or [a, b, c]. Lookups are routed by
     * the bucket key and return only the rows matching all lookup columns.
     *
     * <p>We also support prefix key lookup for partitioned tables. The schema of the lookup columns
     * should contain partition fields and bucket key. In addition, the schema of the lookup columns
     * excluded partition fields should be a prefix of primary key excluded partition fields.
     *
     * <p>Otherwise the columns must exactly match a declared secondary index's column set, in any
     * order. A SYNC index takes precedence over an ASYNC index, which may miss recent matches.
     * Supply key fields in the order passed to this method. For secondary index lookups, a NULL key
     * field yields an empty result.
     *
     * @param lookupColumnNames the specified columns to lookup by
     */
    Lookup lookupBy(List<String> lookupColumnNames);

    /**
     * @see #lookupBy(List) for more details.
     * @param lookupColumnNames the specified columns to lookup by
     */
    default Lookup lookupBy(String... lookupColumnNames) {
        return lookupBy(Arrays.asList(lookupColumnNames));
    }

    /**
     * Enables insert-if-not-exists behavior for the lookup operation. When enabled, if a lookup
     * does not find a matching row, a new row will be inserted with the lookup key values. This
     * feature cannot be used on tables that contain non-nullable columns other than the primary key
     * or auto-increment columns.
     *
     * @return a new Lookup instance with insert-if-not-exists enabled
     */
    Lookup enableInsertIfNotExists();

    /**
     * Disables fallback to lake storage when a Fluss partition is missing. Such lookups return an
     * empty result instead. Lookups of existing Fluss partitions are unaffected.
     *
     * @return a new Lookup instance with historical partition fallback disabled
     */
    Lookup disableHistoricalPartitionFallback();

    /**
     * Creates a {@link Lookuper} instance to lookup rows of a primary key table by the specified
     * lookup columns. By default, the lookup columns are the primary key columns, but can be
     * changed with ({@link #lookupBy(List)}) method.
     *
     * @return the lookuper
     */
    Lookuper createLookuper();

    /**
     * Creates a read-only, full-primary-key lookuper bound to a physical bucket.
     *
     * <p>This method may block while verifying schemas and routing metadata. Keys must route to the
     * supplied bucket. Missing targets fail instead of returning an empty result or falling back to
     * historical partitions. Same-name replacements are never used. Schema verification requires
     * GET_TABLE_SCHEMA version 1 when the verified schema is not already cached.
     *
     * <p>Only primary-key base tables are supported. Index tables, lookups configured via {@link
     * #lookupBy}, insert-if-not-exists, and system partitions are not supported.
     *
     * @param tableBucket the physical bucket to read
     * @return a lookuper using the table's captured schema, without snapshot isolation
     */
    default Lookuper createLookuper(TableBucket tableBucket) {
        throw new UnsupportedOperationException("Physical bucket lookup is not supported.");
    }

    /**
     * Creates a typed variant of {@link #createLookuper(TableBucket)} with the same restrictions.
     *
     * @param pojoClass the lookup key class
     * @param tableBucket the physical bucket to read
     * @param <T> the lookup key type
     * @return the typed lookuper
     */
    default <T> TypedLookuper<T> createTypedLookuper(Class<T> pojoClass, TableBucket tableBucket) {
        throw new UnsupportedOperationException("Physical bucket lookup is not supported.");
    }

    /**
     * Creates a {@link TypedLookuper} instance to lookup rows of a primary key table using POJOs.
     *
     * @param pojoClass the class of the POJO
     * @param <T> the type of the POJO
     * @return the typed lookuper
     */
    <T> TypedLookuper<T> createTypedLookuper(Class<T> pojoClass);
}
