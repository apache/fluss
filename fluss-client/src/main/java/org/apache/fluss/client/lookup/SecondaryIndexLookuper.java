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
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.apache.fluss.client.lookup.AbstractLookuper.copyIfMutable;
import static org.apache.fluss.client.lookup.AbstractLookuper.createFieldGetters;
import static org.apache.fluss.client.lookup.AbstractLookuper.matches;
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
    private final InternalRow.FieldGetter[] indexColumnGettersInLookupKey;
    private final InternalRow.FieldGetter[] indexColumnGettersInMainRow;
    private final InternalRow.FieldGetter[] primaryKeyGetters;
    private final LookupClient lookupClient;
    private final Lookuper mainTableLookuper;
    private final IndexMetadata indexMetadata;
    private final KeyEncoder encoder;
    private final BucketingFunction bucketing = BucketingFunction.of(null);
    private final FixedSchemaDecoder decoder;
    private volatile @Nullable TableNotExistException retiredIndex;

    SecondaryIndexLookuper(
            TableInfo mainTableInfo,
            Schema.Index index,
            List<String> lookupColumns,
            IndexMetadata indexMetadata,
            Lookuper mainTableLookuper,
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
        this.encoder = KeyEncoder.ofIndexKeyEncoder(indexKeyRowType, indexColumns);
        this.decoder = new FixedSchemaDecoder(KvFormat.COMPACTED, indexTableInfo.getSchema());
        this.lookupClient = lookupClient;
        this.indexMetadata = indexMetadata;
        this.mainTableLookuper = mainTableLookuper;
        RowType mainType = mainTableInfo.getRowType();
        this.indexColumnGettersInLookupKey =
                createNullableFieldGetters(mainType.project(lookupColumns), indexColumns);
        this.indexColumnGettersInMainRow = createFieldGetters(mainType, indexColumns);
        this.primaryKeyGetters =
                createFieldGetters(
                        indexTableInfo.getRowType(),
                        mainTableInfo.getSchema().getPrimaryKeyColumnNames());
    }

    @Override
    public CompletableFuture<LookupResult> lookup(InternalRow lookupKey) {
        TableNotExistException retired = retiredIndex;
        if (retired != null) {
            return FutureUtils.completedExceptionally(retired);
        }
        GenericRow indexKey = new GenericRow(indexColumnGettersInLookupKey.length);
        for (int i = 0; i < indexColumnGettersInLookupKey.length; i++) {
            Object value = indexColumnGettersInLookupKey[i].getFieldOrNull(lookupKey);
            if (value == null) {
                return CompletableFuture.completedFuture(new LookupResult(Collections.emptyList()));
            }
            indexKey.setField(i, copyIfMutable(value));
        }
        byte[] prefix = encoder.encodeKey(indexKey);
        int bucket = bucketing.bucketing(prefix, indexMetadata.getBucketCount());
        CompletableFuture<List<byte[]>> response =
                lookupClient.indexPrefixLookup(
                        indexMetadata,
                        bucket,
                        KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, prefix));
        return lookupClient.trackIndexLookup(
                response.exceptionally(this::handleIndexFailure)
                        .thenCompose(
                                values -> {
                                    if (values.isEmpty()) {
                                        return CompletableFuture.completedFuture(
                                                new LookupResult(Collections.emptyList()));
                                    }
                                    return lookupClient
                                            .executeContinuation(
                                                    () -> lookupMainTableRows(values, indexKey))
                                            .thenCompose(future -> future);
                                }));
    }

    private List<byte[]> handleIndexFailure(Throwable error) {
        Throwable cause = stripCompletionException(error);
        if (cause instanceof TableNotExistException) {
            TableNotExistException retired =
                    new TableNotExistException(
                            "Secondary index '"
                                    + indexMetadata.getIndexName()
                                    + "' on "
                                    + indexMetadata.getMainTablePath()
                                    + " is no longer available. Replan the lookup.",
                            cause);
            retiredIndex = retired;
            throw retired;
        }
        throw new CompletionException(cause);
    }

    /** Deduplicates logical primary keys across physical partition incarnations. */
    private CompletableFuture<LookupResult> lookupMainTableRows(
            List<byte[]> values, GenericRow indexKey) {
        Set<GenericRow> seenPrimaryKeys = new HashSet<>((int) (values.size() / 0.75f) + 1);
        List<CompletableFuture<LookupResult>> lookups = new ArrayList<>(values.size());
        for (byte[] value : values) {
            if (Thread.currentThread().isInterrupted()) {
                return FutureUtils.completedExceptionally(
                        new InterruptedException("Index lookup interrupted"));
            }
            MemorySegment segment = MemorySegment.wrap(value);
            short schemaId = KvValueLayout.PLAIN.readSchemaId(segment);
            checkState(
                    schemaId == IndexTableInfo.INDEX_SCHEMA_ID,
                    "Unexpected index schema ID: %s",
                    schemaId);
            InternalRow indexRow = decoder.decode(segment);
            // Each RPC value owns its bytes, so string views remain stable across decodes.
            GenericRow primaryKey = new GenericRow(primaryKeyGetters.length);
            for (int i = 0; i < primaryKeyGetters.length; i++) {
                primaryKey.setField(i, primaryKeyGetters[i].getFieldOrNull(indexRow));
            }
            if (seenPrimaryKeys.add(primaryKey)) {
                lookups.add(mainTableLookuper.lookup(primaryKey));
            }
        }
        return CompletableFuture.allOf(lookups.toArray(new CompletableFuture<?>[0]))
                .thenCompose(
                        ignored ->
                                lookupClient.executeContinuation(
                                        () -> filterMatches(lookups, indexKey)));
    }

    private LookupResult filterMatches(
            List<CompletableFuture<LookupResult>> lookups, GenericRow indexKey) {
        List<InternalRow> result = new ArrayList<>(lookups.size());
        for (CompletableFuture<LookupResult> lookup : lookups) {
            for (InternalRow row : lookup.join().getRowList()) {
                if (matches(row, indexColumnGettersInMainRow, indexKey)) {
                    result.add(row);
                }
            }
        }
        return new LookupResult(result);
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
