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

package org.apache.fluss.flink.source.lookup;

import org.apache.fluss.client.lookup.Lookup;
import org.apache.fluss.client.lookup.LookupType;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.lookup.TypedLookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.writer.Append;
import org.apache.fluss.client.table.writer.BulkLoad;
import org.apache.fluss.client.table.writer.Upsert;
import org.apache.fluss.flink.source.lookup.LookupNormalizer.RemainingFilter;
import org.apache.fluss.flink.utils.FlinkConversions;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;

import org.apache.flink.table.api.TableException;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static java.util.Arrays.asList;
import static org.apache.fluss.client.lookup.LookupType.LOOKUP;
import static org.apache.fluss.client.lookup.LookupType.PREFIX_LOOKUP;
import static org.apache.fluss.metadata.IndexType.SECONDARY;
import static org.apache.fluss.metadata.IndexVisibility.ASYNC;
import static org.apache.fluss.metadata.IndexVisibility.SYNC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link LookupNormalizer} on a table with the BIGINT fields a, b, c, d and e. */
class LookupNormalizerTest {

    private static final RowType SCHEMA = schema();
    private static final int[] PK = {0, 1, 2, 3};
    private static final int[] NONE = {};

    /**
     * Name, lookup keys, primary key, bucket key, partition keys, projection, then the expected
     * lookup type, lookup keys sent to Fluss, and whether the client filters the result. Unless
     * stated, the primary key is (a, b, c, d) and the bucket key a.
     */
    static Stream<Arguments> cases() {
        return Stream.of(
                prefix("bucket key", keys(0), ints(0), false),
                prefix("next primary key", keys(0, 1), ints(0, 1), false),
                prefix("next primary keys", keys(0, 1, 2), ints(0, 1, 2), false),
                prefix("skipped primary key", keys(0, 2), ints(0), true),
                prefix("gap after the prefix", keys(0, 1, 3), ints(0, 1), true),
                prefix("non-key column", keys(0, 1, 4), ints(0, 1), true),
                Arguments.of(
                        "all primary keys",
                        keys(0, 1, 2, 3),
                        PK,
                        ints(0),
                        NONE,
                        null,
                        LOOKUP,
                        ints(0, 1, 2, 3),
                        false),
                Arguments.of(
                        "bucket key (a, b)",
                        keys(0, 1, 2),
                        PK,
                        ints(0, 1),
                        NONE,
                        null,
                        PREFIX_LOOKUP,
                        ints(0, 1, 2),
                        false),
                Arguments.of(
                        "partition key d",
                        keys(0, 1, 3),
                        PK,
                        ints(0),
                        ints(3),
                        null,
                        PREFIX_LOOKUP,
                        ints(0, 1, 3),
                        false),
                Arguments.of(
                        "primary key (b, a, c, d)",
                        keys(0, 1),
                        ints(1, 0, 2, 3),
                        ints(1),
                        NONE,
                        null,
                        PREFIX_LOOKUP,
                        ints(1, 0),
                        false),
                Arguments.of(
                        "projection (d, b, a)",
                        new int[][] {{2}, {1}},
                        PK,
                        ints(0),
                        NONE,
                        ints(3, 1, 0),
                        PREFIX_LOOKUP,
                        ints(0, 1),
                        false));
    }

    private static Arguments prefix(
            String name, int[][] lookupKeys, int[] expectedLookupKeys, boolean clientFilter) {
        return Arguments.of(
                name,
                lookupKeys,
                PK,
                ints(0),
                NONE,
                null,
                PREFIX_LOOKUP,
                expectedLookupKeys,
                clientFilter);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("cases")
    void testLookupKeys(
            String name,
            int[][] lookupKeys,
            int[] primaryKey,
            int[] bucketKey,
            int[] partitionKeys,
            @Nullable int[] projection,
            LookupType expectedType,
            int[] expectedLookupKeys,
            boolean expectedClientFilter) {
        LookupNormalizer normalizer =
                LookupNormalizer.validateAndCreateLookupNormalizer(
                        lookupKeys, primaryKey, bucketKey, partitionKeys, SCHEMA, projection);

        assertThat(normalizer.getLookupType()).isEqualTo(expectedType);
        assertThat(normalizer.getLookupKeyIndexes()).containsExactly(expectedLookupKeys);
        // keys and results differ in every field, so any filter condition rejects the result
        RemainingFilter filter = normalizer.createRemainingFilter(row(lookupKeys.length, 1L));
        assertThat(filter != null && !filter.isMatch(row(5, 2L))).isEqualTo(expectedClientFilter);
    }

    private static Schema.Builder indexedSchema() {
        return Schema.newBuilder()
                .fromRowType(FlinkConversions.toFlussRowType(SCHEMA))
                .primaryKey("a", "b", "c", "d");
    }

    static Stream<Arguments> secondaryIndexPlans() {
        Schema global = indexedSchema().index("by_ac", "a", "c").build();
        Schema reordered = withByBe(ASYNC).index("by_eb", "e", "b").build();
        Schema equalWidth = withByBe(ASYNC).index("by_ce", "c", "e").build();
        Schema equivalent = indexedSchema().index("z", "e").index("a", "e").build();
        return Stream.of(
                Arguments.of(global, keys(0, 1, 2, 3), ints(3), false, LOOKUP, null, PK),
                Arguments.of(
                        global, keys(0, 2, 3), ints(3), false, PREFIX_LOOKUP, null, ints(0, 3)),
                Arguments.of(global, keys(0, 2), ints(3), false, null, "by_ac", ints(0, 2)),
                Arguments.of(reordered, keys(1, 4), NONE, true, null, "by_eb", ints(4, 1)),
                Arguments.of(equalWidth, keys(1, 2, 4), NONE, true, null, "by_ce", ints(2, 4)),
                Arguments.of(equivalent, keys(4), NONE, false, null, "a", ints(4)));
    }

    @ParameterizedTest(name = "{1} -> {4} {5}")
    @MethodSource("secondaryIndexPlans")
    void testSecondaryIndexPlanning(
            Schema schema,
            int[][] keys,
            int[] partitions,
            boolean allowAsync,
            @Nullable LookupType type,
            @Nullable String index,
            int[] expectedKeys) {
        List<Schema.Index> indexes = schema.getIndexes();
        LookupNormalizer plan =
                LookupNormalizer.validateAndCreateLookupNormalizer(
                        keys, PK, ints(0), partitions, SCHEMA, null, indexes, allowAsync);
        assertThat(plan.getLookupType()).isEqualTo(type);
        assertThat(plan.getIndex() == null ? null : plan.getIndex().getIndexName())
                .isEqualTo(index);
        assertThat(plan.getLookupKeyIndexes()).containsExactly(expectedKeys);
    }

    @Test
    void testSecondaryIndexKeyNormalization() {
        LookupNormalizer reorderedIndex =
                plan(withByBe(ASYNC).index("by_eb", "e", "b").build(), true, keys(1, 4));
        assertThat(reorderedIndex.normalizeLookupKey(GenericRowData.of(20L, 50L)))
                .isEqualTo(GenericRowData.of(50L, 20L));

        Schema projected =
                indexedSchema()
                        .index("by_e", "e")
                        .index("by_ce", "c", "e")
                        .index("by_be", "b", "e")
                        .index("by_bce", SECONDARY, asList("b", "c", "e"), ASYNC, null)
                        .build();
        List<Schema.Index> indexes = projected.getIndexes();
        int[] projection = ints(4, 2, 1);
        LookupNormalizer normalizer =
                LookupNormalizer.validateAndCreateLookupNormalizer(
                        keys(0, 1, 2), PK, ints(0), ints(3), SCHEMA, projection, indexes, false);
        assertThat(normalizer.getLookupKeyIndexes()).containsExactly(1, 4);
        GenericRowData key = GenericRowData.of(50L, 30L, 20L);
        assertThat(normalizer.normalizeLookupKey(key)).isEqualTo(GenericRowData.of(20L, 50L));
        RemainingFilter remaining = normalizer.createRemainingFilter(key);
        assertThat(remaining.isMatch(key)).isTrue();
        assertThat(remaining.isMatch(GenericRowData.of(50L, 31L, 20L))).isFalse();

        LookupNormalizer allowAsync =
                LookupNormalizer.validateAndCreateLookupNormalizer(
                        keys(0, 1, 2), PK, ints(0), ints(3), SCHEMA, projection, indexes, true);
        assertThat(allowAsync.getLookupKeyIndexes()).containsExactly(1, 2, 4);
        assertThat(allowAsync.normalizeLookupKey(key)).isEqualTo(GenericRowData.of(20L, 30L, 50L));
    }

    private static LookupNormalizer plan(Schema schema, boolean allowAsync, int[][] keys) {
        return LookupNormalizer.validateAndCreateLookupNormalizer(
                keys, PK, ints(0), NONE, SCHEMA, null, schema.getIndexes(), allowAsync);
    }

    private static Schema.Builder withByBe(IndexVisibility visibility) {
        return indexedSchema().index("by_be", SECONDARY, asList("b", "e"), visibility, null);
    }

    @ParameterizedTest
    @CsvSource({"SYNC,false", "ASYNC,false", "ASYNC,true"})
    void testNoAsyncHintForUncoveredIndex(IndexVisibility visibility, boolean allowAsync) {
        Schema schema = withByBe(visibility).build();
        assertThatThrownBy(() -> plan(schema, allowAsync, keys(1)))
                .isInstanceOf(TableException.class)
                .hasMessageContaining("[b]")
                .hasMessageNotContaining("lookup.allow-async-index");
    }

    @Test
    void testRuntimeIndexValidation() {
        Schema planned = indexedSchema().index("by_e", "e").build();
        LookupNormalizer normalizer = plan(planned, false, keys(4));
        for (Schema invalid : asList(indexedSchema().build(), liveSchema(ASYNC, null))) {
            TestingLookupTable table = new TestingLookupTable(invalid);
            assertThatThrownBy(() -> normalizer.createLookuper(table, SCHEMA, false, true))
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining("by_e")
                    .hasMessageContaining("Replan");
        }

        TestingLookupTable table = new TestingLookupTable(liveSchema(SYNC, 8));
        assertThat(normalizer.createLookuper(table, SCHEMA, false, true)).isSameAs(table.lookuper);
        assertThat(table.columns).containsExactly("e");
    }

    private static final class TestingLookupTable implements Table, Lookup {
        private final TableInfo info;
        private final Lookuper lookuper =
                key -> {
                    throw new UnsupportedOperationException();
                };
        private List<String> columns;

        private TestingLookupTable(Schema schema) {
            info =
                    TableInfo.of(
                            TablePath.of("db", "dim"),
                            1L,
                            1,
                            TableDescriptor.builder().schema(schema).distributedBy(1, "a").build(),
                            "file:///tmp/dim",
                            0L,
                            0L);
        }

        @Override
        public TableInfo getTableInfo() {
            return info;
        }

        @Override
        public Lookup newLookup() {
            return this;
        }

        @Override
        public Lookup lookupBy(List<String> columns) {
            this.columns = columns;
            return this;
        }

        @Override
        public Lookuper createLookuper() {
            return lookuper;
        }

        @Override
        public Scan newScan() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Append newAppend() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Upsert newUpsert() {
            throw new UnsupportedOperationException();
        }

        @Override
        public BulkLoad newBulkLoad() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Lookup enableInsertIfNotExists() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Lookup disableHistoricalPartitionFallback() {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> TypedLookuper<T> createTypedLookuper(Class<T> pojoClass) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {}
    }

    private static Schema liveSchema(IndexVisibility visibility, @Nullable Integer buckets) {
        return indexedSchema()
                .index("by_e", SECONDARY, Collections.singletonList("e"), visibility, buckets)
                .build();
    }

    @Test
    void testNormalizeLookupKeyAndFilter() {
        // (a, c): Fluss is asked for a, the client filters on c
        LookupNormalizer skipped =
                LookupNormalizer.validateAndCreateLookupNormalizer(
                        keys(0, 2), PK, ints(0), NONE, SCHEMA, null);
        assertThat(skipped.normalizeLookupKey(GenericRowData.of(1L, 3L)))
                .isEqualTo(GenericRowData.of(1L));
        RemainingFilter filter = skipped.createRemainingFilter(GenericRowData.of(1L, 3L));
        assertThat(filter.isMatch(GenericRowData.of(1L, 9L, 3L, 9L, 9L))).isTrue();
        assertThat(filter.isMatch(GenericRowData.of(1L, 9L, 4L, 9L, 9L))).isFalse();

        // (a, b) on the primary key (b, a, c, d): the key is reordered to (b, a)
        LookupNormalizer reordered =
                LookupNormalizer.validateAndCreateLookupNormalizer(
                        keys(0, 1), ints(1, 0, 2, 3), ints(1), NONE, SCHEMA, null);
        assertThat(reordered.normalizeLookupKey(GenericRowData.of(1L, 2L)))
                .isEqualTo(GenericRowData.of(2L, 1L));
    }

    @Test
    void testRemainingFilterComparesBinaryByContent() {
        // Primary key (id); Join also has an equality condition on non-key BYTES column.
        RowType schema =
                RowType.of(
                        new LogicalType[] {
                            new BigIntType(), new VarBinaryType(VarBinaryType.MAX_LENGTH)
                        },
                        new String[] {"id", "payload"});
        LookupNormalizer normalizer =
                LookupNormalizer.validateAndCreateLookupNormalizer(
                        keys(0, 1), ints(0), ints(0), NONE, schema, null);
        assertThat(normalizer.normalizeLookupKey(GenericRowData.of(1L, new byte[] {1, 2})))
                .isEqualTo(GenericRowData.of(1L));

        RemainingFilter filter =
                normalizer.createRemainingFilter(GenericRowData.of(1L, new byte[] {1, 2}));
        assertThat(filter).isNotNull();
        // The looked-up row carries a different byte[] instance with the same content.
        assertThat(filter.isMatch(GenericRowData.of(1L, new byte[] {1, 2}))).isTrue();
        assertThat(filter.isMatch(GenericRowData.of(1L, new byte[] {1, 3}))).isFalse();
    }

    private static int[][] keys(int... indexes) {
        return Arrays.stream(indexes).mapToObj(i -> new int[] {i}).toArray(int[][]::new);
    }

    private static int[] ints(int... values) {
        return values;
    }

    private static GenericRowData row(int arity, long value) {
        Object[] fields = new Object[arity];
        Arrays.fill(fields, value);
        return GenericRowData.of(fields);
    }

    private static RowType schema() {
        LogicalType[] types = new LogicalType[5];
        Arrays.fill(types, new BigIntType());
        return RowType.of(types, new String[] {"a", "b", "c", "d", "e"});
    }
}
