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
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.decode.FixedSchemaDecoder;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link SecondaryIndexLookuper}. */
class SecondaryIndexLookuperTest {
    @Test
    void testInterruptedCandidateSubmission() {
        List<String> columns = Collections.singletonList("b");
        AtomicInteger submitted = new AtomicInteger();
        Lookuper reader =
                new SecondaryIndexLookuper(
                        DATA1_SCHEMA_PK,
                        columns,
                        columns,
                        DATA1_SCHEMA_PK.getRowType(),
                        key ->
                                CompletableFuture.completedFuture(
                                        new LookupResult(Arrays.asList(row(1), row(2)))),
                        key -> {
                            submitted.incrementAndGet();
                            Thread.currentThread().interrupt();
                            return CompletableFuture.completedFuture(
                                    new LookupResult(Collections.emptyList()));
                        },
                        task -> task.get());
        try {
            assertThatThrownBy(() -> reader.lookup(row("x")).join())
                    .hasCauseInstanceOf(InterruptedException.class);
            assertThat(submitted.get()).isOne();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void testSnapshotDeduplicationAndRevalidation() {
        AtomicInteger pointLookups = new AtomicInteger();
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.BYTES())
                        .column("v", DataTypes.BYTES().copy(false))
                        .column("s", DataTypes.STRING())
                        .primaryKey("id")
                        .build();
        CompletableFuture<LookupResult> pending = new CompletableFuture<>();
        Lookuper reader =
                new SecondaryIndexLookuper(
                        schema,
                        Arrays.asList("v", "s"),
                        Arrays.asList("s", "v"),
                        schema.getRowType(),
                        key -> {
                            assertThat(key).isEqualTo(row(new byte[] {7}, "x"));
                            return pending;
                        },
                        key -> {
                            pointLookups.incrementAndGet();
                            byte[] id = key.getBytes(0);
                            if (id[0] == 4) {
                                return CompletableFuture.completedFuture(
                                        new LookupResult(Collections.emptyList()));
                            }
                            if (id[0] == 5) {
                                return CompletableFuture.completedFuture(
                                        new LookupResult(row(id, new byte[] {7}, null)));
                            }
                            return CompletableFuture.completedFuture(
                                    new LookupResult(
                                            row(id, new byte[] {7}, id[0] == 3 ? "stale" : "x")));
                        },
                        task -> task.get());
        byte[] value = {7};
        assertThat(reader.lookup(row("x", null)).join().getRowList()).isEmpty();
        byte[] text = {120};
        CompletableFuture<LookupResult> result =
                reader.lookup(row(BinaryString.fromBytes(text), value));
        text[0]++;
        value[0]++;
        pending.complete(
                new LookupResult(
                        Arrays.asList(
                                row(new byte[] {1}),
                                row(new byte[] {1}),
                                row(new byte[] {2}),
                                row(new byte[] {3}),
                                row(new byte[] {4}),
                                row(new byte[] {5}))));
        assertThat(result.join().getRowList())
                .containsExactly(
                        row(new byte[] {1}, new byte[] {7}, "x"),
                        row(new byte[] {2}, new byte[] {7}, "x"));
        assertThat(pointLookups.get()).isEqualTo(5);
    }

    @Test
    void testUnexpectedIndexSchema() {
        FixedSchemaDecoder decoder = new FixedSchemaDecoder(KvFormat.COMPACTED, DATA1_SCHEMA_PK);
        CompletableFuture<List<byte[]>> response = new CompletableFuture<>();
        CompletableFuture<LookupResult> failed =
                SecondaryIndexLookuper.decodeIndexRows(response, decoder);
        response.complete(Collections.singletonList(new byte[4]));
        assertThat(failed).isCompletedExceptionally();
        assertThatThrownBy(failed::join)
                .hasCauseInstanceOf(IllegalStateException.class)
                .hasMessageContaining("schema ID");
    }

    @Test
    void testPointFailures() {
        AtomicInteger pointLookups = new AtomicInteger();
        LookupClient client =
                new LookupClient(
                        new Configuration(), new TestingMetadataUpdater(Collections.emptyMap()));
        RuntimeException cause = new IllegalStateException("point failed");
        CompletionException failure = new CompletionException(new CompletionException(cause));
        try {
            List<String> columns = Collections.singletonList("b");
            Lookuper reader =
                    new SecondaryIndexLookuper(
                            DATA1_SCHEMA_PK,
                            columns,
                            columns,
                            DATA1_SCHEMA_PK.getRowType(),
                            key -> CompletableFuture.completedFuture(new LookupResult(row(1))),
                            key -> {
                                if (pointLookups.incrementAndGet() == 1) {
                                    throw failure;
                                }
                                return FutureUtils.completedExceptionally(failure);
                            },
                            client::executeContinuation);
            assertThatThrownBy(() -> reader.lookup(row("x")).get()).hasCause(cause);
            assertThatThrownBy(() -> reader.lookup(row("x")).get()).hasCause(cause);
        } finally {
            client.close(Duration.ofSeconds(5));
        }
    }

    @Test
    void testShortCircuitsAndRetirement() {
        CompletableFuture<LookupResult> missing = new CompletableFuture<>();
        missing.completeExceptionally(new CompletionException(new TableNotExistException("gone")));
        List<String> columns = Collections.singletonList("b");
        Lookuper reader =
                new SecondaryIndexLookuper(
                        DATA1_SCHEMA_PK,
                        columns,
                        columns,
                        DATA1_SCHEMA_PK.getRowType(),
                        key -> {
                            if (key.equals(row("gone"))) {
                                return missing;
                            }
                            assertThat(key).isEqualTo(row("x"));
                            return CompletableFuture.completedFuture(
                                    new LookupResult(Collections.emptyList()));
                        },
                        key -> {
                            throw new AssertionError();
                        },
                        task -> {
                            throw new AssertionError();
                        });
        assertThat(reader.lookup(row((Object) null)).join().getRowList()).isEmpty();
        assertThat(reader.lookup(row("x")).join().getRowList()).isEmpty();
        for (String value : Arrays.asList("gone", "x")) {
            assertThatThrownBy(() -> reader.lookup(row(value)).join())
                    .hasCauseInstanceOf(TableNotExistException.class)
                    .hasMessageContaining("Replan");
        }
    }
}
