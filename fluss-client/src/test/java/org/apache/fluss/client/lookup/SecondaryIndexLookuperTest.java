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

import org.apache.fluss.exception.LookupLimitExceededException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link SecondaryIndexLookuper}. */
class SecondaryIndexLookuperTest {
    private int pointLookups;
    private int submissions;

    private Lookuper create(Lookuper prefix) {
        return new SecondaryIndexLookuper(
                DATA1_SCHEMA_PK,
                Arrays.asList("b", "a"),
                Arrays.asList("a", "b"),
                DATA1_SCHEMA_PK.getRowType(),
                prefix,
                key -> {
                    pointLookups++;
                    return CompletableFuture.completedFuture(
                            new LookupResult(row(key.getInt(0), "x")));
                },
                task -> {
                    submissions++;
                    task.run();
                });
    }

    @Test
    void testSnapshotAndRevalidation() {
        CompletableFuture<LookupResult> pending = new CompletableFuture<>();
        Lookuper lookup =
                create(
                        key -> {
                            assertThat(key).isEqualTo(row("x", 1));
                            return pending;
                        });
        assertThat(lookup.lookup(row(1, null)).join().getRowList()).isEmpty();
        byte[] bytes = {120};
        CompletableFuture<LookupResult> result =
                lookup.lookup(row(1, BinaryString.fromBytes(bytes)));
        bytes[0]++;
        pending.complete(new LookupResult(Arrays.asList(row(1), row(1), row(2))));
        assertThat(result.join().getRowList()).containsExactly(row(1, "x"));
        assertThat(pointLookups).isEqualTo(2);
    }

    @Test
    void testAsyncPointFailure() {
        CompletableFuture<LookupResult> point = new CompletableFuture<>();
        SecondaryIndexLookuper.LookupContinuation task =
                new SecondaryIndexLookuper.LookupContinuation(() -> point);
        task.run();
        RuntimeException cause = new IllegalStateException("point failed");
        point.completeExceptionally(new CompletionException(new CompletionException(cause)));
        assertThatThrownBy(task::get).hasCause(cause);
    }

    @Test
    void testEmptyOrFailedPrefixSkipsContinuation() {
        LookupResult result = new LookupResult(java.util.Collections.emptyList());
        Lookuper empty = create(key -> CompletableFuture.completedFuture(result));
        assertThat(empty.lookup(row(1, "x")).join().getRowList()).isEmpty();
        for (RuntimeException error :
                Arrays.asList(
                        new LookupLimitExceededException("limit"),
                        new TableNotExistException("gone"))) {
            Lookuper lookup = create(key -> FutureUtils.completedExceptionally(error));
            assertThatThrownBy(() -> lookup.lookup(row(1, "x")).join()).hasCause(error);
        }
        assertThat(submissions).isZero();
    }
}
