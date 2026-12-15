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
import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.row.BinaryString;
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
import java.util.concurrent.Executor;
import java.util.function.Supplier;

import static org.apache.fluss.utils.ExceptionUtils.stripCompletionException;
import static org.apache.fluss.utils.Preconditions.checkArgument;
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
    private final LookupClient client;
    private final Executor worker;
    private final int maxCandidates;
    private final Lookuper mainTableLookuper;
    private final IndexMetadata indexMetadata;
    private final KeyEncoder encoder;
    private final BucketingFunction bucketing = BucketingFunction.of(null);
    private final FixedSchemaDecoder decoder;

    @Nullable
    static Schema.Index findMatchingIndex(Schema schema, List<String> columns) {
        Set<String> requested = new HashSet<>(columns);
        if (requested.size() != columns.size()) {
            return null;
        }
        Schema.Index asyncIndex = null;
        for (Schema.Index index : schema.getIndexes()) {
            if (index.getIndexType() == IndexType.SECONDARY
                    && index.getColumnNames().size() == requested.size()
                    && requested.containsAll(index.getColumnNames())) {
                if (index.getVisibility() == IndexVisibility.SYNC) {
                    return index;
                }
                if (asyncIndex == null) {
                    asyncIndex = index;
                }
            }
        }
        return asyncIndex;
    }

    static SecondaryIndexLookuper create(
            TableInfo table,
            SchemaGetter schemaGetter,
            Schema.Index index,
            List<String> columns,
            FlussConnection connection) {
        int maxCandidates =
                connection
                        .getConfiguration()
                        .get(ConfigOptions.CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES);
        checkArgument(
                maxCandidates > 0,
                "%s must be positive.",
                ConfigOptions.CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES.key());
        IndexMetadata metadata =
                connection
                        .getMetadataUpdater()
                        .resolveIndexMetadata(
                                table.getTablePath(), table.getTableId(), index.getIndexName());
        LookupClient client = connection.getOrCreateLookupClient();
        // Global indexes only cover active Fluss partitions.
        Lookuper mainTable =
                new PrimaryKeyLookuper(
                        table, schemaGetter, connection.getMetadataUpdater(), client, false, false);
        return new SecondaryIndexLookuper(
                table,
                index,
                columns,
                metadata,
                mainTable,
                client,
                maxCandidates,
                connection.getOrCreateIndexLookupExecutor());
    }

    SecondaryIndexLookuper(
            TableInfo mainTableInfo,
            Schema.Index index,
            List<String> lookupColumns,
            IndexMetadata indexMetadata,
            Lookuper mainTableLookuper,
            LookupClient client,
            int maxCandidates,
            Executor worker) {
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
        this.client = client;
        this.maxCandidates = maxCandidates;
        this.worker = worker;
        this.indexMetadata = indexMetadata;
        this.mainTableLookuper = mainTableLookuper;
        RowType mainType = mainTableInfo.getRowType();
        this.indexColumnGettersInLookupKey =
                createFieldGetters(mainType.project(lookupColumns), indexColumns);
        this.indexColumnGettersInMainRow = createFieldGetters(mainType, indexColumns);
        this.primaryKeyGetters =
                createFieldGetters(
                        indexTableInfo.getRowType(),
                        mainTableInfo.getSchema().getPrimaryKeyColumnNames());
    }

    @Override
    public CompletableFuture<LookupResult> lookup(InternalRow lookupKey) {
        GenericRow indexKey = new GenericRow(indexColumnGettersInLookupKey.length);
        for (int i = 0; i < indexColumnGettersInLookupKey.length; i++) {
            Object value = indexColumnGettersInLookupKey[i].getFieldOrNull(lookupKey);
            if (value == null) {
                return CompletableFuture.completedFuture(new LookupResult(Collections.emptyList()));
            }
            // The caller may reuse key buffers before either RPC completes.
            if (value instanceof BinaryString) {
                value = ((BinaryString) value).copy();
            } else if (value instanceof byte[]) {
                value = ((byte[]) value).clone();
            }
            indexKey.setField(i, value);
        }
        byte[] prefix = encoder.encodeKey(indexKey);
        int bucket = bucketing.bucketing(prefix, indexMetadata.getBucketCount());
        CompletableFuture<List<byte[]>> response =
                client.prefixLookup(
                        indexMetadata.getMainTablePath(),
                        new TableBucket(indexMetadata.getIndexTableId(), bucket),
                        KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, prefix),
                        indexMetadata.getBucketCount(),
                        maxCandidates);
        return response.exceptionally(this::handleIndexFailure)
                .thenCompose(
                        values ->
                                values.isEmpty()
                                        ? CompletableFuture.completedFuture(
                                                new LookupResult(Collections.emptyList()))
                                        : submit(() -> lookupMainTableRows(values, indexKey)));
    }

    private CompletableFuture<LookupResult> submit(
            Supplier<CompletableFuture<LookupResult>> action) {
        LookupContinuation task = new LookupContinuation(action);
        worker.execute(task);
        return task;
    }

    // The queued task is also the future, so shutdownNow can cancel work that never ran.
    private static final class LookupContinuation extends CompletableFuture<LookupResult>
            implements Runnable {
        private Supplier<CompletableFuture<LookupResult>> action;

        private LookupContinuation(Supplier<CompletableFuture<LookupResult>> action) {
            this.action = action;
        }

        @Override
        public void run() {
            // Release the captured candidates while the point lookups are in flight.
            Supplier<CompletableFuture<LookupResult>> task = action;
            action = null;
            try {
                task.get()
                        .whenComplete(
                                (rows, error) ->
                                        FutureUtils.doForward(
                                                rows,
                                                error == null
                                                        ? null
                                                        : stripCompletionException(error),
                                                this));
            } catch (Throwable failure) {
                completeExceptionally(stripCompletionException(failure));
            }
        }
    }

    private List<byte[]> handleIndexFailure(Throwable error) {
        Throwable cause = stripCompletionException(error);
        if (cause instanceof TableNotExistException) {
            throw new TableNotExistException(
                    "Secondary index '"
                            + indexMetadata.getIndexName()
                            + "' on "
                            + indexMetadata.getMainTablePath()
                            + " is no longer available. Replan the lookup.",
                    cause);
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
                                submit(
                                        () ->
                                                CompletableFuture.completedFuture(
                                                        recheckIndexHits(lookups, indexKey))));
    }

    private LookupResult recheckIndexHits(
            List<CompletableFuture<LookupResult>> lookups, GenericRow indexKey) {
        List<InternalRow> result = new ArrayList<>(lookups.size());
        for (CompletableFuture<LookupResult> lookup : lookups) {
            for (InternalRow row : lookup.join().getRowList()) {
                if (matchesIndexKey(row, indexKey)) {
                    result.add(row);
                }
            }
        }
        return new LookupResult(result);
    }

    private boolean matchesIndexKey(InternalRow row, GenericRow indexKey) {
        for (int i = 0; i < indexColumnGettersInMainRow.length; i++) {
            if (!Objects.deepEquals(
                    indexColumnGettersInMainRow[i].getFieldOrNull(row), indexKey.getField(i))) {
                return false;
            }
        }
        return true;
    }

    private static InternalRow.FieldGetter[] createFieldGetters(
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
