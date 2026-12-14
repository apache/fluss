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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.predicate.Equal;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.RowType;

import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.apache.fluss.client.lookup.AbstractLookuper.createFieldGetters;
import static org.apache.fluss.client.lookup.AbstractLookuper.snapshotLookupKey;
import static org.apache.fluss.utils.ExceptionUtils.stripCompletionException;

/**
 * Resolves global index candidates and validates them against current main table rows.
 *
 * <p>The two reads do not share a snapshot. Rechecking the indexed columns removes stale hits, but
 * cannot recover matches missing from an asynchronous index.
 */
@Internal
@NotThreadSafe
final class SecondaryIndexLookuper implements Lookuper {
    private final RowType lookupType;
    private final InternalRow.FieldGetter[] idxColumnGettersInLookupKey;
    private final InternalRow.FieldGetter[] idxColumnGettersInMainRow;
    private final InternalRow.FieldGetter[] primaryKeyGetters;
    private final Lookuper indexPrefixLookuper;
    private final Lookuper mainTablePointLookuper;
    private final Consumer<LookupContinuation> submitContinuation;

    SecondaryIndexLookuper(
            Schema mainSchema,
            List<String> indexColumns,
            List<String> lookupColumns,
            RowType indexRowType,
            Lookuper indexPrefixLookuper,
            Lookuper mainTablePointLookuper,
            Consumer<LookupContinuation> submitContinuation) {
        RowType mainType = mainSchema.getRowType();
        this.lookupType = mainType.project(indexColumns);
        this.idxColumnGettersInLookupKey =
                createFieldGetters(mainType.project(lookupColumns), indexColumns);
        this.idxColumnGettersInMainRow = createFieldGetters(mainType, indexColumns);
        this.primaryKeyGetters =
                createFieldGetters(indexRowType, mainSchema.getPrimaryKeyColumnNames());
        this.indexPrefixLookuper = indexPrefixLookuper;
        this.mainTablePointLookuper = mainTablePointLookuper;
        this.submitContinuation = submitContinuation;
    }

    /** Pins this lookuper to the physical index selected during discovery. */
    static SecondaryIndexLookuper create(
            TableInfo mainTableInfo,
            Schema.Index index,
            List<String> lookupColumns,
            Cluster.IndexMetadata indexMetadata,
            Lookuper mainTablePointLookuper,
            MetadataUpdater metadataUpdater,
            LookupClient lookupClient) {
        IndexTableInfo indexTableInfo =
                IndexTableInfo.derive(
                        mainTableInfo,
                        index,
                        indexMetadata.getIndexTableId(),
                        indexMetadata.getBucketCount(),
                        Collections.emptyMap(),
                        null);
        Lookuper prefix =
                new PrefixKeyLookuper(
                        indexTableInfo,
                        indexMetadata,
                        metadataUpdater,
                        lookupClient,
                        lookupClient.secondaryIndexMaxCandidates());
        return new SecondaryIndexLookuper(
                mainTableInfo.getSchema(),
                index.getColumnNames(),
                lookupColumns,
                indexTableInfo.getRowType(),
                prefix,
                mainTablePointLookuper,
                lookupClient::executeContinuation);
    }

    @Override
    public CompletableFuture<LookupResult> lookup(InternalRow lookupKey) {
        for (int i = 0; i < idxColumnGettersInLookupKey.length; i++) {
            if (lookupKey.isNullAt(i)) {
                return CompletableFuture.completedFuture(new LookupResult(Collections.emptyList()));
            }
        }
        Object[] expectedIdxValues = snapshotLookupKey(lookupKey, idxColumnGettersInLookupKey);
        return indexPrefixLookuper
                .lookup(GenericRow.of(expectedIdxValues))
                .thenCompose(
                        hop1Result -> {
                            if (hop1Result.getRowList().isEmpty()) {
                                return CompletableFuture.completedFuture(hop1Result);
                            }
                            LookupContinuation continuation =
                                    new LookupContinuation(
                                            () ->
                                                    doHop2(
                                                            hop1Result.getRowList(),
                                                            expectedIdxValues));
                            submitContinuation.accept(continuation);
                            return continuation;
                        });
    }

    /**
     * Submits at most one point lookup per logical primary key, excluding the physical partition
     * ID. Concurrent continuations share the point lookuper's mutable encoders, not its returned
     * futures.
     */
    private CompletableFuture<LookupResult> doHop2(
            List<InternalRow> indexRows, Object[] expectedIdxValues) {
        Set<GenericRow> seenBasePrimaryKeys = new HashSet<>();
        List<CompletableFuture<LookupResult>> lookups = new ArrayList<>();
        for (InternalRow indexRow : indexRows) {
            GenericRow basePk = GenericRow.of(snapshotLookupKey(indexRow, primaryKeyGetters));
            if (seenBasePrimaryKeys.add(basePk)) {
                synchronized (mainTablePointLookuper) {
                    lookups.add(mainTablePointLookuper.lookup(basePk));
                }
            }
        }
        return CompletableFuture.allOf(lookups.toArray(new CompletableFuture<?>[0]))
                .thenApply(
                        ignored -> {
                            List<InternalRow> matches = new ArrayList<>();
                            for (CompletableFuture<LookupResult> lookup : lookups) {
                                for (InternalRow row : lookup.join().getRowList()) {
                                    if (idxColsMatch(expectedIdxValues, row)) {
                                        matches.add(row);
                                    }
                                }
                            }
                            return new LookupResult(matches);
                        });
    }

    private boolean idxColsMatch(Object[] expectedIdxValues, InternalRow mainRow) {
        for (int i = 0; i < expectedIdxValues.length; i++) {
            Object actual = idxColumnGettersInMainRow[i].getFieldOrNull(mainRow);
            if (actual == null
                    || !Equal.INSTANCE.test(
                            lookupType.getTypeAt(i), actual, expectedIdxValues[i])) {
                return false;
            }
        }
        return true;
    }

    /** Moves potentially blocking point lookup submission off the RPC completion thread. */
    static final class LookupContinuation extends CompletableFuture<LookupResult>
            implements Runnable {
        private final Supplier<CompletableFuture<LookupResult>> lookup;

        LookupContinuation(Supplier<CompletableFuture<LookupResult>> lookup) {
            this.lookup = lookup;
        }

        @Override
        public void run() {
            try {
                lookup.get()
                        .whenComplete(
                                (result, error) -> {
                                    if (error == null) {
                                        complete(result);
                                    } else {
                                        completeExceptionally(stripCompletionException(error));
                                    }
                                });
            } catch (Throwable error) {
                completeExceptionally(stripCompletionException(error));
            }
        }
    }
}
