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

import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.PaddingRow;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link SecondaryIndexLookuper}. */
class SecondaryIndexLookuperTest {
    private final Schema schema =
            Schema.newBuilder()
                    .column("id", DataTypes.BYTES())
                    .column("v", DataTypes.BYTES().copy(false))
                    .column("s", DataTypes.STRING())
                    .primaryKey("id")
                    .index("idx", "v", "s")
                    .build();
    private final TableInfo table =
            TableInfo.of(
                    TablePath.of("db", "t"),
                    1,
                    1,
                    TableDescriptor.builder()
                            .schema(schema)
                            .distributedBy(1)
                            .build()
                            .withReplicationFactor(1),
                    "dir",
                    0,
                    0);
    private final Schema.Index index = schema.getIndexes().get(0);
    private final IndexMetadata metadata = new IndexMetadata(2, 1, table.getTablePath(), "idx", 1);
    private final IndexTableInfo indexTable =
            IndexTableInfo.derive(table, index, 2, 1, Collections.emptyMap(), null);
    private CompletableFuture<List<byte[]>> response = new CompletableFuture<>();
    private final TestingMetadataUpdater updater =
            new TestingMetadataUpdater(Collections.emptyMap());
    private final LookupClient client =
            new LookupClient(new Configuration(), updater) {
                @Override
                public CompletableFuture<List<byte[]>> prefixLookup(
                        TablePath path,
                        TableBucket bucket,
                        byte[] key,
                        int count,
                        int maxCandidates) {
                    assertThat(path).isEqualTo(table.getTablePath());
                    assertThat(bucket.getTableId()).isEqualTo(metadata.getIndexTableId());
                    assertThat(count).isEqualTo(metadata.getBucketCount());
                    assertThat(maxCandidates).isEqualTo(1024);
                    return response;
                }
            };
    private final ExecutorService worker = Executors.newSingleThreadExecutor();
    private final GenericRow key = row("x", new byte[] {7});

    @AfterEach
    void close() {
        client.close(Duration.ofSeconds(5));
        worker.shutdownNow();
    }

    private Lookuper reader(Lookuper mainTable) {
        return new SecondaryIndexLookuper(
                table, index, Arrays.asList("s", "v"), metadata, mainTable, client, 1024, worker);
    }

    private byte[] candidate(int id) {
        return ValueEncoder.encodeValue(
                (short) IndexTableInfo.INDEX_SCHEMA_ID,
                compactedRow(
                        indexTable.getRowType(),
                        new Object[] {new byte[] {7}, "x", new byte[] {(byte) id}}));
    }

    @Test
    void testLookupPlanning() {
        List<String> columns = Collections.singletonList("v");
        List<String> keys = Collections.singletonList("k");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("id", "k")
                        .index("composite", "a", "b")
                        .index("full", "id", "k")
                        .index("pk", "id")
                        .index("slow", IndexType.SECONDARY, columns, IndexVisibility.ASYNC, null)
                        .index("fast", "v")
                        .index("async", IndexType.SECONDARY, keys, IndexVisibility.ASYNC, null)
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(schema).distributedBy(1, "id").build();
        TableInfo info =
                TableInfo.of(
                        table.getTablePath(),
                        1L,
                        1,
                        descriptor.withReplicationFactor(1),
                        null,
                        0,
                        0);
        Lookup lookup = new TableLookup(info, null, updater, client);
        assertThat(lookup.lookupBy("id").createLookuper()).isInstanceOf(PrefixKeyLookuper.class);
        assertThatThrownBy(() -> lookup.lookupBy("id", "k").createLookuper())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Please use primary key lookup");
        assertThat(SecondaryIndexLookuper.findMatchingIndex(schema, columns).getIndexName())
                .isEqualTo("fast");
        assertThat(SecondaryIndexLookuper.findMatchingIndex(schema, keys).getIndexName())
                .isEqualTo("async");
        assertThat(
                        SecondaryIndexLookuper.findMatchingIndex(schema, Arrays.asList("b", "a"))
                                .getIndexName())
                .isEqualTo("composite");
        assertThat(SecondaryIndexLookuper.findMatchingIndex(schema, Arrays.asList("v", "v")))
                .isNull();
        assertThat(
                        SecondaryIndexLookuper.findMatchingIndex(
                                schema, Collections.singletonList("unknown")))
                .isNull();
    }

    @Test
    void testInterruptedCandidateSubmission() {
        AtomicInteger submitted = new AtomicInteger();
        Lookuper reader =
                reader(
                        primaryKey -> {
                            submitted.incrementAndGet();
                            Thread.currentThread().interrupt();
                            return CompletableFuture.completedFuture(
                                    new LookupResult(Collections.emptyList()));
                        });
        response.complete(Arrays.asList(candidate(1), candidate(2)));
        assertThatThrownBy(() -> reader.lookup(key).join())
                .hasCauseInstanceOf(InterruptedException.class);
        assertThat(submitted.get()).isOne();
    }

    @Test
    void testSnapshotDeduplicationAndRevalidation() {
        AtomicInteger pointLookups = new AtomicInteger();
        Lookuper reader =
                reader(
                        primaryKey -> {
                            pointLookups.incrementAndGet();
                            byte[] id = primaryKey.getBytes(0);
                            if (id[0] == 4) {
                                return CompletableFuture.completedFuture(
                                        new LookupResult(Collections.emptyList()));
                            }
                            String text = id[0] == 5 ? null : id[0] == 3 ? "stale" : "x";
                            return CompletableFuture.completedFuture(
                                    new LookupResult(row(id, new byte[] {7}, text)));
                        });
        byte[] value = {7};
        assertThat(reader.lookup(row("x", null)).join().getRowList()).isEmpty();
        byte[] text = {120};
        GenericRow input = row(BinaryString.fromBytes(text), value);
        CompletableFuture<LookupResult> result = reader.lookup(input);
        text[0]++;
        value[0]++;
        input.setField(0, null);
        response.complete(
                Arrays.asList(
                        candidate(1),
                        candidate(1),
                        candidate(2),
                        candidate(3),
                        candidate(4),
                        candidate(5)));
        assertThat(result.join().getRowList())
                .containsExactly(
                        row(new byte[] {1}, new byte[] {7}, "x"),
                        row(new byte[] {2}, new byte[] {7}, "x"));
        assertThat(pointLookups.get()).isEqualTo(5);
    }

    @Test
    void testSubmissionAndRecheckShareWorker() throws Exception {
        CompletableFuture<LookupResult> first = new CompletableFuture<>();
        CompletableFuture<LookupResult> second = new CompletableFuture<>();
        CompletableFuture<Thread> submitted = new CompletableFuture<>();
        CompletableFuture<Thread> secondSubmitted = new CompletableFuture<>();
        Lookuper reader =
                reader(
                        primaryKey -> {
                            if (primaryKey.getBytes(0)[0] == 1) {
                                submitted.complete(Thread.currentThread());
                                return first;
                            }
                            secondSubmitted.complete(Thread.currentThread());
                            return second;
                        });
        CompletableFuture<LookupResult> result = reader.lookup(key);
        response.complete(Arrays.asList(candidate(1), candidate(2)));
        Thread worker = submitted.get(5, TimeUnit.SECONDS);
        assertThat(worker).isNotSameAs(Thread.currentThread());
        assertThat(secondSubmitted.get(5, TimeUnit.SECONDS)).isSameAs(worker);
        // Drain the submission task before completing the point responses on another thread.
        CompletableFuture.runAsync(() -> {}, this.worker).get(5, TimeUnit.SECONDS);
        PaddingRow one = currentRow(1, worker);
        PaddingRow two = currentRow(2, worker);
        second.complete(new LookupResult(two));
        first.complete(new LookupResult(one));
        assertThat(result.get(5, TimeUnit.SECONDS).getRowList()).containsExactly(one, two);
    }

    private PaddingRow currentRow(int id, Thread worker) {
        return new PaddingRow(3) {
            @Override
            public byte[] getBytes(int pos) {
                assertThat(Thread.currentThread()).isSameAs(worker);
                return super.getBytes(pos);
            }
        }.replaceRow(row(new byte[] {(byte) id}, new byte[] {7}, "x"));
    }

    @Test
    void testQueuedAndLateIndexResponsesOnShutdown() throws Exception {
        CompletableFuture<Void> started = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        worker.execute(
                () -> {
                    started.complete(null);
                    release.join();
                });
        try {
            started.get(5, TimeUnit.SECONDS);
            Lookuper reader =
                    reader(
                            pk -> {
                                throw new AssertionError();
                            });
            response.complete(Collections.singletonList(candidate(1)));
            CompletableFuture<LookupResult> queued = reader.lookup(key);
            response = new CompletableFuture<>();
            CompletableFuture<LookupResult> late = reader.lookup(key);
            List<Runnable> tasks = worker.shutdownNow();
            assertThat(tasks).hasSize(1);
            ((Future<?>) tasks.get(0)).cancel(false);
            assertThatThrownBy(() -> queued.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(CancellationException.class);
            response.complete(Collections.singletonList(candidate(2)));
            assertThatThrownBy(() -> late.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(RejectedExecutionException.class);
        } finally {
            release.complete(null);
        }
    }

    @Test
    void testUnexpectedIndexSchema() {
        response.complete(Collections.singletonList(new byte[4]));
        assertThatThrownBy(
                        () ->
                                reader(
                                                k -> {
                                                    throw new AssertionError();
                                                })
                                        .lookup(key)
                                        .join())
                .hasCauseInstanceOf(IllegalStateException.class)
                .hasMessageContaining("schema ID");
    }

    @Test
    void testPointFailures() {
        AtomicInteger pointLookups = new AtomicInteger();
        RuntimeException cause = new IllegalStateException("point failed");
        CompletionException failure = new CompletionException(new CompletionException(cause));
        response.complete(Collections.singletonList(candidate(1)));
        Lookuper reader =
                reader(
                        primaryKey -> {
                            if (pointLookups.incrementAndGet() == 1) {
                                throw failure;
                            }
                            return FutureUtils.completedExceptionally(failure);
                        });
        assertThatThrownBy(() -> reader.lookup(key).get()).hasCause(cause);
        assertThatThrownBy(() -> reader.lookup(key).get()).hasCause(cause);
    }

    @Test
    void testShortCircuitsAndMissingIndex() {
        Lookuper reader =
                reader(
                        k -> {
                            throw new AssertionError();
                        });
        assertThat(reader.lookup(row((Object) null, new byte[] {7})).join().getRowList()).isEmpty();
        response.complete(Collections.emptyList());
        assertThat(reader.lookup(key).join().getRowList()).isEmpty();
        response =
                FutureUtils.completedExceptionally(
                        new CompletionException(new TableNotExistException("gone")));
        assertThatThrownBy(() -> reader.lookup(key).join())
                .hasCauseInstanceOf(TableNotExistException.class)
                .hasMessageContaining("Replan");
    }
}
