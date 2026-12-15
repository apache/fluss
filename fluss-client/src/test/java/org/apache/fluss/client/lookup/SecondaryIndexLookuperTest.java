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
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.Schema;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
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
    private final LookupClient client =
            new LookupClient(
                    new Configuration(), new TestingMetadataUpdater(Collections.emptyMap())) {
                @Override
                CompletableFuture<List<byte[]>> prefixLookup(PrefixLookupQuery query) {
                    assertThat(query.tableBucket().getTableId())
                            .isEqualTo(metadata.getIndexTableId());
                    assertThat(query.maxCandidates()).isEqualTo(1024);
                    return response;
                }
            };
    private final SecondaryIndexLookup indexLookup =
            new SecondaryIndexLookup(new Configuration(), client);
    private final GenericRow key = row("x", new byte[] {7});

    @AfterEach
    void close() {
        closeLookup(Duration.ofSeconds(5));
    }

    private void closeLookup(Duration timeout) {
        client.close(indexLookup.drain(timeout));
    }

    private Lookuper reader(Lookuper mainTable) {
        return new SecondaryIndexLookuper(
                table, index, Arrays.asList("s", "v"), metadata, mainTable, indexLookup);
    }

    private byte[] candidate(int id) {
        return ValueEncoder.encodeValue(
                (short) IndexTableInfo.INDEX_SCHEMA_ID,
                compactedRow(
                        indexTable.getRowType(),
                        new Object[] {new byte[] {7}, "x", new byte[] {(byte) id}}));
    }

    @Test
    void testInvalidIndexLimit() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES, 0);
        LookupClient transport =
                new LookupClient(conf, new TestingMetadataUpdater(Collections.emptyMap()));
        try {
            assertThatThrownBy(() -> new SecondaryIndexLookup(conf, transport))
                    .isInstanceOf(IllegalArgumentException.class);
        } finally {
            transport.close(Duration.ZERO);
        }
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
        CompletableFuture.runAsync(() -> {}, indexLookup.worker()).get(5, TimeUnit.SECONDS);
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
    void testCloseWhilePointLookupIsPending() throws Exception {
        CompletableFuture<LookupResult> point = new CompletableFuture<>();
        CompletableFuture<Void> submitted = new CompletableFuture<>();
        Lookuper reader =
                reader(
                        primaryKey -> {
                            submitted.complete(null);
                            return point;
                        });
        response.complete(Collections.singletonList(candidate(1)));
        CompletableFuture<LookupResult> result = reader.lookup(key);
        submitted.get(5, TimeUnit.SECONDS);
        Thread closer = new Thread(() -> closeLookup(Duration.ofSeconds(10)));
        closer.start();
        try {
            waitUntil(
                    () -> closer.getState() == Thread.State.TIMED_WAITING || !closer.isAlive(),
                    Duration.ofSeconds(5),
                    "Close did not wait for the pending point lookup");
        } finally {
            point.complete(new LookupResult(row(new byte[] {1}, new byte[] {7}, "x")));
        }
        closer.join(5000);
        assertThat(closer.isAlive()).isFalse();
        assertThat(result.get(5, TimeUnit.SECONDS).getRowList()).hasSize(1);
    }

    @Test
    void testCloseFromCompletionCallback() throws Exception {
        Lookuper reader =
                reader(
                        k ->
                                CompletableFuture.completedFuture(
                                        new LookupResult(Collections.emptyList())));
        CompletableFuture<Void> closed =
                reader.lookup(key).thenRun(() -> closeLookup(Duration.ofMillis(Long.MAX_VALUE)));
        response.complete(Collections.singletonList(candidate(1)));
        closed.get(5, TimeUnit.SECONDS);
    }

    @Test
    void testForcedShutdownFailsRunningQueuedAndRejectedLookups() throws Exception {
        CompletableFuture<Void> submitted = new CompletableFuture<>();
        CompletableFuture<LookupResult> blocked = new CompletableFuture<>();
        Lookuper reader =
                reader(
                        k -> {
                            submitted.complete(null);
                            return CompletableFuture.completedFuture(blocked.join());
                        });
        response.complete(Collections.singletonList(candidate(1)));
        CompletableFuture<LookupResult> running = reader.lookup(key);
        try {
            submitted.get(5, TimeUnit.SECONDS);
            CompletableFuture<LookupResult> queued = reader.lookup(key);
            response = new CompletableFuture<>();
            AtomicInteger lateSubmissions = new AtomicInteger();
            CompletableFuture<LookupResult> pending =
                    reader(
                                    k -> {
                                        lateSubmissions.incrementAndGet();
                                        return blocked;
                                    })
                            .lookup(key);
            closeLookup(Duration.ZERO);
            response.complete(Collections.singletonList(candidate(2)));
            assertThat(pending).isCompletedExceptionally();
            assertThat(lateSubmissions.get()).isZero();
            assertThat(running).isCompletedExceptionally();
            assertThat(queued).isCompletedExceptionally();
        } finally {
            blocked.complete(new LookupResult(Collections.emptyList()));
        }
    }

    @Test
    void testGracefulCloseReleasesLeaderlessIndex() throws Exception {
        CompletableFuture<Void> resolving = new CompletableFuture<>();
        TestingMetadataUpdater updater =
                new TestingMetadataUpdater(Collections.emptyMap()) {
                    @Override
                    public int leaderForIndex(IndexMetadata index, int bucket) {
                        resolving.complete(null);
                        throw new LeaderNotAvailableException("no leader");
                    }
                };
        LookupClient transport = new LookupClient(new Configuration(), updater);
        SecondaryIndexLookup realClient = new SecondaryIndexLookup(new Configuration(), transport);
        try {
            Lookuper reader =
                    new SecondaryIndexLookuper(
                            table,
                            index,
                            Arrays.asList("s", "v"),
                            metadata,
                            k -> {
                                throw new AssertionError();
                            },
                            realClient);
            CompletableFuture<LookupResult> result = reader.lookup(key);
            resolving.get(5, TimeUnit.SECONDS);
            realClient.drain(Duration.ofSeconds(5));
            assertThatThrownBy(result::join).hasCauseInstanceOf(LeaderNotAvailableException.class);
        } finally {
            realClient.drain(Duration.ZERO);
            transport.close(Duration.ZERO);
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
    void testShortCircuitsAndRetirement() {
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
        for (int i = 0; i < 2; i++) {
            assertThatThrownBy(() -> reader.lookup(key).join())
                    .hasCauseInstanceOf(TableNotExistException.class)
                    .hasMessageContaining("Replan");
            response = CompletableFuture.completedFuture(Collections.emptyList());
        }
    }
}
