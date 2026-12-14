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

import org.apache.fluss.bucketing.BucketingFunction;
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.decode.FixedSchemaDecoder;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.concurrent.FutureUtils;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.apache.fluss.client.lookup.AbstractLookuper.copyIfMutable;
import static org.apache.fluss.client.lookup.AbstractLookuper.createFieldGetters;
import static org.apache.fluss.client.lookup.AbstractLookuper.snapshotLookupKey;
import static org.apache.fluss.utils.ExceptionUtils.stripCompletionException;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Resolves global index candidates and validates them against current main table rows.
 *
 * <p>The two reads do not share a snapshot. Rechecking the indexed columns removes stale hits, but
 * cannot recover matches missing from an asynchronous index.
 */
@NotThreadSafe
final class SecondaryIndexLookuper implements Lookuper {
    /** Implementations must serialize tasks because PrimaryKeyLookuper is not thread-safe. */
    @FunctionalInterface
    interface ContinuationExecutor {
        CompletableFuture<LookupResult> execute(Supplier<CompletableFuture<LookupResult>> task);
    }

    private final InternalRow.FieldGetter[] indexColumnGettersInLookupKey;
    private final InternalRow.FieldGetter[] indexColumnGettersInMainRow;
    private final InternalRow.FieldGetter[] primaryKeyGetters;
    private final Function<InternalRow, CompletableFuture<LookupResult>> indexLookup;
    private final String indexDescription;
    private final Lookuper mainTablePointLookuper;
    private final ContinuationExecutor continuationExecutor;
    private volatile @Nullable TableNotExistException retiredIndex;

    SecondaryIndexLookuper(
            Schema mainSchema,
            List<String> indexColumns,
            List<String> lookupColumns,
            RowType indexRowType,
            Function<InternalRow, CompletableFuture<LookupResult>> indexLookup,
            Lookuper mainTablePointLookuper,
            ContinuationExecutor continuationExecutor) {
        this(
                mainSchema,
                indexColumns,
                lookupColumns,
                indexRowType,
                indexLookup,
                mainTablePointLookuper,
                continuationExecutor,
                "Secondary index");
    }

    private SecondaryIndexLookuper(
            Schema mainSchema,
            List<String> indexColumns,
            List<String> lookupColumns,
            RowType indexRowType,
            Function<InternalRow, CompletableFuture<LookupResult>> indexLookup,
            Lookuper mainTablePointLookuper,
            ContinuationExecutor continuationExecutor,
            String indexDescription) {
        this.indexDescription = indexDescription;
        RowType mainType = mainSchema.getRowType();
        this.indexColumnGettersInLookupKey =
                createNullableFieldGetters(mainType.project(lookupColumns), indexColumns);
        this.indexColumnGettersInMainRow = createFieldGetters(mainType, indexColumns);
        this.primaryKeyGetters =
                createFieldGetters(indexRowType, mainSchema.getPrimaryKeyColumnNames());
        this.indexLookup = indexLookup;
        this.mainTablePointLookuper = mainTablePointLookuper;
        this.continuationExecutor = continuationExecutor;
    }

    /** Pins this lookuper to the physical index selected during discovery. */
    static SecondaryIndexLookuper create(
            TableInfo mainTableInfo,
            Schema.Index index,
            List<String> lookupColumns,
            IndexMetadata indexMetadata,
            Lookuper mainTablePointLookuper,
            LookupClient lookupClient) {
        IndexTableInfo indexTableInfo =
                IndexTableInfo.derive(
                        mainTableInfo,
                        index,
                        indexMetadata.getIndexTableId(),
                        indexMetadata.getBucketCount(),
                        Collections.emptyMap(),
                        null);
        List<String> indexColumns = index.getColumnNames();
        RowType indexKeyRowType = indexTableInfo.getRowType().project(indexColumns);
        KeyEncoder encoder = KeyEncoder.ofIndexKeyEncoder(indexKeyRowType, indexColumns);
        BucketingFunction bucketing = BucketingFunction.of(null);
        FixedSchemaDecoder decoder =
                new FixedSchemaDecoder(KvFormat.COMPACTED, indexTableInfo.getSchema());
        return new SecondaryIndexLookuper(
                mainTableInfo.getSchema(),
                indexColumns,
                lookupColumns,
                indexTableInfo.getRowType(),
                key -> {
                    byte[] prefix = encoder.encodeKey(key);
                    int bucket = bucketing.bucketing(prefix, indexMetadata.getBucketCount());
                    CompletableFuture<List<byte[]>> response =
                            lookupClient.indexPrefixLookup(
                                    indexMetadata,
                                    bucket,
                                    KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, prefix),
                                    lookupClient.secondaryIndexMaxCandidates());
                    return decodeIndexRows(response, decoder);
                },
                mainTablePointLookuper,
                lookupClient::executeContinuation,
                "Secondary index '"
                        + indexMetadata.getIndexName()
                        + "' on "
                        + indexMetadata.getMainTablePath());
    }

    static CompletableFuture<LookupResult> decodeIndexRows(
            CompletableFuture<List<byte[]>> response, FixedSchemaDecoder decoder) {
        return response.thenApply(
                values -> {
                    List<InternalRow> rows = new ArrayList<>(values.size());
                    for (byte[] value : values) {
                        MemorySegment segment = MemorySegment.wrap(value);
                        short schemaId = KvValueLayout.PLAIN.readSchemaId(segment);
                        checkState(
                                schemaId == IndexTableInfo.INDEX_SCHEMA_ID,
                                "Unexpected index schema ID: %s",
                                schemaId);
                        rows.add(decoder.decode(segment));
                    }
                    return new LookupResult(rows);
                });
    }

    @Override
    public CompletableFuture<LookupResult> lookup(InternalRow lookupKey) {
        TableNotExistException retired = retiredIndex;
        if (retired != null) {
            return FutureUtils.completedExceptionally(retired);
        }
        Object[] expectedIndexValues = new Object[indexColumnGettersInLookupKey.length];
        for (int i = 0; i < expectedIndexValues.length; i++) {
            Object value = indexColumnGettersInLookupKey[i].getFieldOrNull(lookupKey);
            if (value == null) {
                return CompletableFuture.completedFuture(new LookupResult(Collections.emptyList()));
            }
            expectedIndexValues[i] = copyIfMutable(value);
        }
        return indexLookup
                .apply(GenericRow.of(expectedIndexValues))
                .exceptionally(this::handleIndexFailure)
                .thenCompose(
                        indexResult -> {
                            if (indexResult.getRowList().isEmpty()) {
                                return CompletableFuture.completedFuture(indexResult);
                            }
                            return continuationExecutor.execute(
                                    () ->
                                            lookupMainTableRows(
                                                    indexResult.getRowList(), expectedIndexValues));
                        });
    }

    private LookupResult handleIndexFailure(Throwable error) {
        Throwable cause = stripCompletionException(error);
        if (cause instanceof TableNotExistException) {
            TableNotExistException retired =
                    new TableNotExistException(
                            indexDescription + " is no longer available. Replan the lookup.",
                            cause);
            retiredIndex = retired;
            throw retired;
        }
        throw new CompletionException(cause);
    }

    /** Deduplicates logical primary keys across physical partition incarnations. */
    private CompletableFuture<LookupResult> lookupMainTableRows(
            List<InternalRow> indexRows, Object[] expectedIndexValues) {
        Set<GenericRow> seenBasePrimaryKeys = new HashSet<>();
        List<CompletableFuture<LookupResult>> lookups = new ArrayList<>(indexRows.size());
        for (InternalRow indexRow : indexRows) {
            if (Thread.currentThread().isInterrupted()) {
                return FutureUtils.completedExceptionally(
                        new InterruptedException("Index lookup interrupted"));
            }
            GenericRow basePk = GenericRow.of(snapshotLookupKey(indexRow, primaryKeyGetters));
            if (seenBasePrimaryKeys.add(basePk)) {
                lookups.add(mainTablePointLookuper.lookup(basePk));
            }
        }
        return CompletableFuture.allOf(lookups.toArray(new CompletableFuture<?>[0]))
                .thenApply(
                        ignored -> {
                            List<InternalRow> matches = new ArrayList<>();
                            for (CompletableFuture<LookupResult> lookup : lookups) {
                                for (InternalRow row : lookup.join().getRowList()) {
                                    if (indexColumnsMatch(expectedIndexValues, row)) {
                                        matches.add(row);
                                    }
                                }
                            }
                            return new LookupResult(matches);
                        });
    }

    private boolean indexColumnsMatch(Object[] expectedIndexValues, InternalRow mainRow) {
        for (int i = 0; i < expectedIndexValues.length; i++) {
            Object actual = indexColumnGettersInMainRow[i].getFieldOrNull(mainRow);
            if (!Objects.deepEquals(actual, expectedIndexValues[i])) {
                return false;
            }
        }
        return true;
    }

    private static InternalRow.FieldGetter[] createNullableFieldGetters(
            RowType rowType, List<String> columns) {
        InternalRow.FieldGetter[] getters = new InternalRow.FieldGetter[columns.size()];
        for (int i = 0; i < getters.length; i++) {
            int index = rowType.getFieldIndex(columns.get(i));
            // Always check nullability on caller lookup keys, even when the schema column is
            // NOT NULL, so null lookup keys short-circuit cleanly to an empty result.
            getters[i] = InternalRow.createFieldGetter(rowType.getTypeAt(index).copy(true), index);
        }
        return getters;
    }
}
