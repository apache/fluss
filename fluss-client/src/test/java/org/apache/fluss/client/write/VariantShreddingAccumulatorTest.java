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

package org.apache.fluss.client.write;

import org.apache.fluss.client.metrics.TestingWriterMetricGroup;
import org.apache.fluss.cluster.BucketLocation;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.compression.ArrowCompressionType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ArrowBatchData;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.fluss.types.variant.VariantStatisticsCollector.DEFAULT_MAX_TRACKED_FIELDS;
import static org.apache.fluss.utils.BytesUtils.toArray;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises automatic layout selection through the actual accumulator and pooled Arrow writers. */
class VariantShreddingAccumulatorTest {
    private static final TablePath PATH = TablePath.of("db", "variants");
    private static final PhysicalTablePath PHYSICAL_PATH = PhysicalTablePath.of(PATH);
    private static final Variant TEXT = Variant.fromJson("{\"x\":\"text\"}");
    private static final Variant BOOLEAN = Variant.fromJson("{\"y\":true}");
    private static final Variant MISSING_DICTIONARY =
            new Variant(Variant.emptyMetadata(), TEXT.value());
    private static final ServerNode NODE =
            new ServerNode(1, "localhost", 90, ServerType.TABLET_SERVER);

    @ParameterizedTest
    @EnumSource(ArrowCompressionType.class)
    void testFailedSamplingDiscardsOnlyBatchStatistics(ArrowCompressionType compression)
            throws Exception {
        TableInfo table = tableInfo(compression);
        Cluster cluster = cluster(table);
        RecordAccumulator accumulator = accumulator(3, 64 * 1024, true);
        try {
            append(accumulator, cluster, table, 1, TEXT);
            assertThatThrownBy(() -> append(accumulator, cluster, table, 2, MISSING_DICTIONARY))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            append(accumulator, cluster, table, 3, BOOLEAN);
            drainAndAssert(accumulator, cluster, table, null, TEXT, BOOLEAN);

            // Neither of the accepted rows in the failed batch contributes to the next layout.
            append(accumulator, cluster, table, 4, TEXT);
            drainAndAssert(accumulator, cluster, table, null, TEXT);
            append(accumulator, cluster, table, 5, TEXT);
            append(accumulator, cluster, table, 6, TEXT);
            drainAndAssert(accumulator, cluster, table, null, TEXT, TEXT);

            // A batch with a physical layout must also remain usable after a failed append.
            append(accumulator, cluster, table, 7, TEXT);
            assertThatThrownBy(() -> append(accumulator, cluster, table, 8, MISSING_DICTIONARY))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            append(accumulator, cluster, table, 9, BOOLEAN);
            drainAndAssert(accumulator, cluster, table, "x", TEXT, BOOLEAN);
        } finally {
            close(accumulator);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {DEFAULT_MAX_TRACKED_FIELDS - 1, DEFAULT_MAX_TRACKED_FIELDS})
    void testInvalidOffsetsRejectedAtFieldLimit(int fieldCount) throws Exception {
        TableInfo table = tableInfo(ArrowCompressionType.NONE);
        Cluster cluster = cluster(table);
        RecordAccumulator accumulator = accumulator(1, 64 * 1024, true);
        Variant wide =
                Variant.fromJson(
                        IntStream.range(0, fieldCount)
                                .mapToObj(i -> "\"a" + i + "\":true")
                                .collect(Collectors.joining(",", "{", "}")));
        try {
            append(accumulator, cluster, table, 1, wide);
            // Both names sort after all retained fields. A rejected row must not disable
            // validation for subsequent appends, even if the collector is already full.
            for (String name : Arrays.asList("y", "z")) {
                Variant invalid = invalidChildOffset(name);
                assertThatThrownBy(() -> append(accumulator, cluster, table, 2, invalid))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("Invalid Variant child offset");
            }
            append(accumulator, cluster, table, 3, TEXT);
            drainAndAssert(accumulator, cluster, table, null, wide, TEXT);
            assertThat(accumulator.hasIncomplete()).isFalse();
        } finally {
            close(accumulator);
        }
    }

    private static Variant invalidChildOffset(String name) {
        Variant object = Variant.fromJson("{\"" + name + "\":true}");
        byte[] value = object.value().clone();
        // In this single-field object, point the child at the end of the payload.
        value[3] = value[4];
        return new Variant(object.metadata(), value);
    }

    @Test
    void testFailedFirstAppendReleasesArrowWriter() throws Exception {
        TableInfo table = tableInfo(ArrowCompressionType.NONE);
        Cluster cluster = cluster(table);
        RecordAccumulator accumulator = accumulator(1, 64 * 1024, true);
        try {
            assertThatThrownBy(() -> append(accumulator, cluster, table, 1, MISSING_DICTIONARY))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThat(accumulator.hasIncomplete()).isFalse();
            append(accumulator, cluster, table, 2, TEXT);
            drainAndAssert(accumulator, cluster, table, null, TEXT);
        } finally {
            // Closing the root allocator fails if the rejected batch still owns Arrow buffers.
            close(accumulator);
        }
    }

    @ParameterizedTest
    @EnumSource(ArrowCompressionType.class)
    void testSamplingAcrossFlushRetryAndRecycling(ArrowCompressionType compression)
            throws Exception {
        TableInfo table = tableInfo(compression);
        Cluster cluster = cluster(table);
        RecordAccumulator accumulator = accumulator(4, 64 * 1024, true);
        try {
            append(accumulator, cluster, table, 0, TEXT);
            append(accumulator, cluster, table, 1, TEXT);
            ReadyWriteBatch batch = drain(accumulator, cluster);
            assertBatch(batch, table, null, TEXT, TEXT);
            byte[] original = toArray(batch.writeBatch().build().getByteBuf().nioBuffer());
            for (int i = 0; i < 3; i++) {
                accumulator.reEnqueue(batch);
                ReadyWriteBatch retried = drain(accumulator, cluster);
                assertThat(retried.writeBatch()).isSameAs(batch.writeBatch());
                assertThat(toArray(retried.writeBatch().build().getByteBuf().nioBuffer()))
                        .isEqualTo(original);
            }
            complete(accumulator, batch);

            append(accumulator, cluster, table, 2, BOOLEAN);
            batch = drain(accumulator, cluster);
            assertBatch(batch, table, null, BOOLEAN);
            complete(accumulator, batch);

            // Crossing the sample threshold cannot change an open batch's physical layout.
            append(accumulator, cluster, table, 3, TEXT);
            append(accumulator, cluster, table, 4, TEXT);
            batch = drain(accumulator, cluster);
            assertBatch(batch, table, null, TEXT, TEXT);
            complete(accumulator, batch);

            append(accumulator, cluster, table, 5, TEXT);
            batch = drain(accumulator, cluster);
            assertBatch(batch, table, "x", TEXT);
            complete(accumulator, batch);

            // The old layout persists for this batch; unexpected values must survive in fallback.
            for (int id = 6; id < 9; id++) {
                append(accumulator, cluster, table, id, BOOLEAN);
            }
            batch = drain(accumulator, cluster);
            assertBatch(batch, table, "x", BOOLEAN, BOOLEAN, BOOLEAN);
            complete(accumulator, batch);

            append(accumulator, cluster, table, 9, BOOLEAN);
            batch = drain(accumulator, cluster);
            assertBatch(batch, table, "x", BOOLEAN);
            complete(accumulator, batch);

            for (int id = 10; id < 13; id++) {
                append(accumulator, cluster, table, id, BOOLEAN);
            }
            batch = drain(accumulator, cluster);
            assertBatch(batch, table, "x", BOOLEAN, BOOLEAN, BOOLEAN);
            complete(accumulator, batch);

            append(accumulator, cluster, table, 13, BOOLEAN);
            batch = drain(accumulator, cluster);
            assertBatch(batch, table, "y", BOOLEAN);
            complete(accumulator, batch);
        } finally {
            close(accumulator);
        }
        // Restarting the underlying client writer must discard both layouts and samples.
        accumulator = accumulator(4, 64 * 1024, true);
        try {
            append(accumulator, cluster, table, 14, TEXT);
            ReadyWriteBatch batch = drain(accumulator, cluster);
            assertBatch(batch, table, null, TEXT);
            complete(accumulator, batch);
        } finally {
            close(accumulator);
        }
    }

    @ParameterizedTest
    @EnumSource(ArrowCompressionType.class)
    void testInferredIntegerWidthAndFallback(ArrowCompressionType compression) throws Exception {
        TableInfo table = tableInfo(compression);
        Cluster cluster = cluster(table);
        Variant small = Variant.fromJson("{\"x\":1}");
        Variant wide = Variant.fromJson("{\"x\":200}");
        Variant[] samples = new Variant[10];
        Arrays.fill(samples, small);
        samples[9] = wide;
        RecordAccumulator accumulator = accumulator(samples.length, 64 * 1024, true);
        try {
            for (int i = 0; i < samples.length; i++) {
                append(accumulator, cluster, table, i, samples[i]);
            }
            ReadyWriteBatch ready = drain(accumulator, cluster);
            try {
                assertBatch(ready, table, null, samples);
            } finally {
                complete(accumulator, ready);
            }

            append(accumulator, cluster, table, 10, small);
            append(accumulator, cluster, table, 11, wide);
            ready = drain(accumulator, cluster);
            try {
                assertBatch(ready, table, "x", small, wide);
                LogRecordBatch batch =
                        MemoryLogRecords.pointToBytesView(ready.writeBatch().build())
                                .batches()
                                .iterator()
                                .next();
                try (LogRecordReadContext context =
                                LogRecordReadContext.createArrowReadContext(
                                        table.getRowType(),
                                        table.getSchemaId(),
                                        new TestingSchemaGetter(table.getSchemaInfo()));
                        ArrowBatchData data = batch.loadArrowBatch(context)) {
                    org.apache.arrow.vector.complex.StructVector field =
                            ((org.apache.arrow.vector.complex.StructVector)
                                            data.getVectorSchemaRoot().getVector("payload"))
                                    .getChild(
                                            "typed_value",
                                            org.apache.arrow.vector.complex.StructVector.class)
                                    .getChild(
                                            "x",
                                            org.apache.arrow.vector.complex.StructVector.class);
                    assertThat(field.getChild("typed_value"))
                            .isInstanceOf(org.apache.arrow.vector.TinyIntVector.class);
                    assertThat(field.getChild("typed_value").getObject(0)).isEqualTo((byte) 1);
                    assertThat(field.getChild("value").isNull(0)).isTrue();
                    assertThat(field.getChild("typed_value").isNull(1)).isTrue();
                    assertThat(field.getChild("value").getObject(1))
                            .isEqualTo(wide.getFieldByName("x").value());
                }
            } finally {
                complete(accumulator, ready);
            }
        } finally {
            close(accumulator);
        }
    }

    @ParameterizedTest
    @EnumSource(ArrowCompressionType.class)
    void testAbortedOpenBatchDoesNotContributeSamples(ArrowCompressionType compression)
            throws Exception {
        TableInfo table = tableInfo(compression);
        Cluster cluster = cluster(table);
        RecordAccumulator accumulator = accumulator(2, 64 * 1024, true);
        RuntimeException failure = new RuntimeException("abort before closing the batch");
        try {
            for (int i = 0; i < 2; i++) {
                accumulator.append(
                        WriteRecord.forArrowAppend(
                                table, PHYSICAL_PATH, GenericRow.of(i, TEXT), null),
                        (bucket, offset, rowResult, error) -> assertThat(error).isSameAs(failure),
                        cluster);
            }
            accumulator.abortAllBatches(failure);

            for (int i = 0; i < 3; i++) {
                append(accumulator, cluster, table, i + 2, BOOLEAN);
                ReadyWriteBatch batch = drain(accumulator, cluster);
                try {
                    assertBatch(batch, table, i == 2 ? "y" : null, BOOLEAN);
                } finally {
                    complete(accumulator, batch);
                }
            }
        } finally {
            close(accumulator);
        }
    }

    @ParameterizedTest
    @EnumSource(ArrowCompressionType.class)
    void testDisabledShredding(ArrowCompressionType compression) throws Exception {
        TableInfo table = tableInfo(compression);
        Cluster cluster = cluster(table);
        RecordAccumulator accumulator = accumulator(1, 64 * 1024, false);
        try {
            for (int i = 0; i < 3; i++) {
                append(accumulator, cluster, table, i, TEXT);
                ReadyWriteBatch batch = drain(accumulator, cluster);
                assertBatch(batch, table, null, TEXT);
                complete(accumulator, batch);
            }
        } finally {
            close(accumulator);
        }
    }

    @ParameterizedTest
    @EnumSource(ArrowCompressionType.class)
    void testFullBatchBoundary(ArrowCompressionType compression) throws Exception {
        TableInfo table = tableInfo(compression);
        Cluster cluster = cluster(table);
        RecordAccumulator accumulator = accumulator(1, 1024, true);
        Variant large =
                Variant.fromJson(
                        "{\"x\":\"" + String.join("", Collections.nCopies(8192, "v")) + "\"}");
        try {
            append(accumulator, cluster, table, 0, large);
            WriteBatch first = accumulator.getReadyDeque(PHYSICAL_PATH, 0).getFirst();
            int count = 1;
            // A byte-sized batch is a soft limit, including with compression estimation.
            while (accumulator.getReadyDeque(PHYSICAL_PATH, 0).size() == 1 && count < 100) {
                append(accumulator, cluster, table, count++, large);
            }
            assertThat(accumulator.getReadyDeque(PHYSICAL_PATH, 0)).hasSize(2);
            ReadyWriteBatch batch = drain(accumulator, cluster);
            assertThat(batch.writeBatch()).isSameAs(first);
            assertBatch(
                    batch,
                    table,
                    null,
                    Collections.nCopies(count - 1, large).toArray(new Variant[0]));
            complete(accumulator, batch);
            batch = drain(accumulator, cluster);
            assertBatch(batch, table, "x", large);
            complete(accumulator, batch);
        } finally {
            close(accumulator);
        }
    }

    private static RecordAccumulator accumulator(
            int minSampleSize, int batchSize, boolean enabled) {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, enabled);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, minSampleSize);
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ZERO);
        conf.set(ConfigOptions.CLIENT_WRITER_DYNAMIC_BATCH_SIZE_ENABLED, false);
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, new MemorySize(batchSize));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE, new MemorySize(batchSize));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, new MemorySize(4 * 1024 * 1024));
        return new RecordAccumulator(
                conf,
                new IdempotenceManager(false, 5, null, null, false),
                TestingWriterMetricGroup.newInstance(),
                new ManualClock());
    }

    private static void append(
            RecordAccumulator accumulator, Cluster cluster, TableInfo table, int id, Variant value)
            throws Exception {
        accumulator.append(
                WriteRecord.forArrowAppend(table, PHYSICAL_PATH, GenericRow.of(id, value), null),
                (bucket, offset, rowResult, error) -> assertThat(error).isNull(),
                cluster);
    }

    private static ReadyWriteBatch drain(RecordAccumulator accumulator, Cluster cluster)
            throws Exception {
        List<ReadyWriteBatch> batches =
                accumulator
                        .drain(cluster, Collections.singleton(NODE.id()), Integer.MAX_VALUE)
                        .get(NODE.id());
        assertThat(batches).hasSize(1);
        return batches.get(0);
    }

    private static void complete(RecordAccumulator accumulator, ReadyWriteBatch batch) {
        batch.writeBatch().complete();
        accumulator.deallocate(batch.writeBatch());
    }

    private static void close(RecordAccumulator accumulator) {
        accumulator.close();
        accumulator.abortAllBatches(new RuntimeException("test cleanup"));
        accumulator.destroyResources();
    }

    private static void drainAndAssert(
            RecordAccumulator accumulator,
            Cluster cluster,
            TableInfo table,
            String selectedField,
            Variant... expected)
            throws Exception {
        ReadyWriteBatch batch = drain(accumulator, cluster);
        try {
            assertBatch(batch, table, selectedField, expected);
        } finally {
            complete(accumulator, batch);
        }
    }

    private static void assertBatch(
            ReadyWriteBatch ready, TableInfo table, String selectedField, Variant... expected)
            throws Exception {
        LogRecordBatch batch =
                MemoryLogRecords.pointToBytesView(ready.writeBatch().build())
                        .batches()
                        .iterator()
                        .next();
        assertThat(ready.writeBatch().getRecordCount()).isEqualTo(expected.length);
        assertThat(batch.getRecordCount()).isEqualTo(expected.length);
        try (LogRecordReadContext context =
                LogRecordReadContext.createArrowReadContext(
                        table.getRowType(),
                        table.getSchemaId(),
                        new TestingSchemaGetter(table.getSchemaInfo()))) {
            try (ArrowBatchData data = batch.loadArrowBatch(context)) {
                List<org.apache.arrow.vector.types.pojo.Field> children =
                        data.getVectorSchemaRoot().getVector("payload").getField().getChildren();
                assertThat(
                                children.stream()
                                        .map(org.apache.arrow.vector.types.pojo.Field::getName)
                                        .collect(Collectors.toList()))
                        .containsExactlyElementsOf(
                                selectedField == null
                                        ? Arrays.asList("metadata", "value")
                                        : Arrays.asList("metadata", "value", "typed_value"));
                if (selectedField != null) {
                    assertThat(children.get(2).getChildren())
                            .extracting(org.apache.arrow.vector.types.pojo.Field::getName)
                            .containsExactly(selectedField);
                }
            }
            try (CloseableIterator<LogRecord> records = batch.records(context)) {
                for (Variant value : expected) {
                    assertThat(records.hasNext()).isTrue();
                    assertThat(records.next().getRow().getVariant(1)).isEqualTo(value);
                }
                assertThat(records.hasNext()).isFalse();
            }
        }
    }

    private static TableInfo tableInfo(ArrowCompressionType compression) {
        return TableInfo.of(
                PATH,
                1,
                1,
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("payload", DataTypes.VARIANT())
                                        .build())
                        .distributedBy(1)
                        .property(
                                ConfigOptions.TABLE_LOG_ARROW_COMPRESSION_TYPE.key(),
                                compression.name())
                        .build(),
                "",
                0,
                0);
    }

    private static Cluster cluster(TableInfo table) {
        return new Cluster(
                Collections.singletonMap(NODE.id(), NODE),
                null,
                Collections.singletonMap(
                        PHYSICAL_PATH,
                        Collections.singletonList(
                                new BucketLocation(
                                        PHYSICAL_PATH,
                                        table.getTableId(),
                                        0,
                                        NODE.id(),
                                        new int[] {NODE.id()}))),
                Collections.singletonMap(PATH, table.getTableId()),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap());
    }
}
