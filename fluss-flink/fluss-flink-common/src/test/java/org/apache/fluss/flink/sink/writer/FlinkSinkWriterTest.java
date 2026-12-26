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

package org.apache.fluss.flink.sink.writer;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.flink.row.OperationType;
import org.apache.fluss.flink.sink.serializer.RowDataSerializationSchema;
import org.apache.fluss.flink.utils.FlinkConversions;
import org.apache.fluss.flink.utils.FlinkTestBase;
import org.apache.fluss.metadata.AggFunctions;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.types.DataTypes;

import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.Metric;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.util.InterceptingOperatorMetricGroup;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.CharType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link org.apache.fluss.flink.sink.writer.FlinkSinkWriter}. */
public class FlinkSinkWriterTest extends FlinkTestBase {
    private static final String DEFAULT_SINK_DB = "test-sink-db";

    private final TablePath sinkTablePath =
            tableNames.tablePath(DEFAULT_SINK_DB, "test-sink-table");

    private static final TableDescriptor TABLE_DESCRIPTOR =
            TableDescriptor.builder()
                    .schema(
                            Schema.newBuilder()
                                    .column("id", org.apache.fluss.types.DataTypes.INT())
                                    .column("name", org.apache.fluss.types.DataTypes.CHAR(10))
                                    .build())
                    .build();

    @ParameterizedTest
    @ValueSource(strings = {"", "1"})
    void testSinkMetrics(String clientId) throws Exception {
        admin.createDatabase(sinkTablePath.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
        createTable(sinkTablePath, TABLE_DESCRIPTOR);

        Configuration flussConf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
        flussConf.set(ConfigOptions.CLIENT_ID, clientId);

        InterceptingOperatorMetricGroup interceptingOperatorMetricGroup =
                new InterceptingOperatorMetricGroup();
        MockWriterInitContext mockWriterInitContext =
                new MockWriterInitContext(interceptingOperatorMetricGroup);
        FlinkSinkWriter<RowData> flinkSinkWriter =
                createSinkWriter(flussConf, mockWriterInitContext.getMailboxExecutor());

        flinkSinkWriter.initialize(mockWriterInitContext.metricGroup());
        flinkSinkWriter.write(
                GenericRowData.of(1, StringData.fromString("a")), new MockSinkWriterContext());
        flinkSinkWriter.flush(false);

        Metric currentSendTime = interceptingOperatorMetricGroup.get(MetricNames.CURRENT_SEND_TIME);
        assertThat(currentSendTime).isInstanceOf(Gauge.class);
        // the default send latency is -1, so check it is >= 0, as the latency maybe very small 0ms
        assertThat(((Gauge<Long>) currentSendTime).getValue()).isGreaterThanOrEqualTo(0);

        Metric numRecordSend = interceptingOperatorMetricGroup.get(MetricNames.NUM_RECORDS_SEND);
        assertThat(numRecordSend).isInstanceOf(Counter.class);
        assertThat(((Counter) numRecordSend).getCount()).isGreaterThan(0);

        flinkSinkWriter.close();
    }

    @Test
    void testFlussSchemaChange() throws Exception {
        admin.createDatabase(sinkTablePath.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
        createTable(sinkTablePath, TABLE_DESCRIPTOR);
        admin.alterTable(
                        sinkTablePath,
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "c1",
                                        DataTypes.STRING(),
                                        null,
                                        TableChange.ColumnPosition.last())),
                        false)
                .get();

        Configuration clientConfig = FLUSS_CLUSTER_EXTENSION.getClientConfig();

        MockWriterInitContext mockWriterInitContext =
                new MockWriterInitContext(new InterceptingOperatorMetricGroup());
        try (FlinkSinkWriter<RowData> writer =
                createSinkWriter(clientConfig, mockWriterInitContext.getMailboxExecutor())) {
            writer.initialize(mockWriterInitContext.metricGroup());
            // case1: write data which is matched flink schema.
            writer.write(
                    GenericRowData.of(1, StringData.fromString("a")), new MockSinkWriterContext());
            writer.flush(false);

            // case2: write data which lacks the last column of flink schema
            writer.write(GenericRowData.of(1), new MockSinkWriterContext());
            writer.flush(false);

            // case3: write data which has reorder column of flink schema
            assertThatThrownBy(
                            () ->
                                    writer.write(
                                            GenericRowData.of(StringData.fromString("a"), 1),
                                            new MockSinkWriterContext()))
                    .rootCause()
                    .isExactlyInstanceOf(ClassCastException.class)
                    .satisfiesAnyOf(
                            // JDK8 format: no "class" prefix.
                            e ->
                                    assertThat(e.getMessage())
                                            .contains(
                                                    "org.apache.flink.table.data.binary.BinaryStringData cannot be cast to java.lang.Integer"),
                            e ->
                                    assertThat(e.getMessage())
                                            .contains(
                                                    "class org.apache.flink.table.data.binary.BinaryStringData cannot be cast to class java.lang.Integer"));
            writer.flush(false);
        }
    }

    @Test
    void testRetractSinkRestartAfterAddColumn() throws Exception {
        Schema planned =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("total", DataTypes.BIGINT(), AggFunctions.SUM())
                        .primaryKey("id")
                        .build();
        admin.createDatabase(sinkTablePath.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
        createTable(
                sinkTablePath,
                TableDescriptor.builder()
                        .schema(planned)
                        .property("table.merge-engine", "aggregation")
                        .build());
        admin.alterTable(
                        sinkTablePath,
                        Arrays.asList(
                                TableChange.addColumn(
                                        "last",
                                        DataTypes.INT(),
                                        null,
                                        TableChange.ColumnPosition.last(),
                                        AggFunctions.LAST_VALUE()),
                                TableChange.addColumn(
                                        "mx",
                                        DataTypes.INT(),
                                        null,
                                        TableChange.ColumnPosition.last(),
                                        AggFunctions.MAX())),
                        false)
                .get();
        RowType plannedRowType = FlinkConversions.toFlinkRowType(planned.getRowType());
        MockWriterInitContext failingContext =
                new MockWriterInitContext(new InterceptingOperatorMetricGroup());
        Configuration nonIdempotentConf =
                new Configuration(FLUSS_CLUSTER_EXTENSION.getClientConfig());
        nonIdempotentConf.set(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE, false);
        assertThatThrownBy(
                        () ->
                                new UpsertSinkWriter<>(
                                        sinkTablePath,
                                        nonIdempotentConf,
                                        plannedRowType,
                                        null,
                                        failingContext.getMailboxExecutor(),
                                        RowDataSerializationSchema.forRetract(),
                                        null,
                                        true))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("client.writer.enable-idempotence");
        UpsertSinkWriter<RowData> failingWriter =
                new UpsertSinkWriter<>(
                        sinkTablePath,
                        FLUSS_CLUSTER_EXTENSION.getClientConfig(),
                        plannedRowType,
                        null,
                        failingContext.getMailboxExecutor(),
                        RowDataSerializationSchema.forRetract(),
                        null,
                        true);
        assertThatThrownBy(() -> failingWriter.initialize(failingContext.metricGroup()))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("ADD COLUMN")
                .hasMessageContaining("Recompile");
        assertThat(failingWriter.table).isNull();
        assertThat(failingWriter.flinkMetricRegistry).isNull();
        failingWriter.close();

        try (Table table = conn.getTable(sinkTablePath)) {
            UpsertWriter seed = table.newUpsert().createWriter();
            seed.upsert(GenericRow.of(1, 10L, 7, 9)).get();
            MockWriterInitContext context =
                    new MockWriterInitContext(new InterceptingOperatorMetricGroup());
            try (UpsertSinkWriter<RowData> writer =
                    new UpsertSinkWriter<>(
                            sinkTablePath,
                            FLUSS_CLUSTER_EXTENSION.getClientConfig(),
                            plannedRowType,
                            new int[] {0, 1},
                            context.getMailboxExecutor(),
                            RowDataSerializationSchema.forRetract(),
                            null,
                            true)) {
                writer.initialize(context.metricGroup());
                writer.write(
                        GenericRowData.ofKind(RowKind.UPDATE_BEFORE, 1, 3L),
                        new MockSinkWriterContext());
                writer.flush(false);
            }
            InternalRow result =
                    table.newLookup()
                            .createLookuper()
                            .lookup(GenericRow.of(1))
                            .get()
                            .getSingletonRow();
            assertThat(result.getLong(1)).isEqualTo(7L);
            assertThat(result.getInt(2)).isEqualTo(7);
            assertThat(result.getInt(3)).isEqualTo(9);
        }
    }

    @Test
    void testExplicitRetractRequiresOptIn() throws Exception {
        Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).primaryKey("id").build();
        MockWriterInitContext context =
                new MockWriterInitContext(new InterceptingOperatorMetricGroup());
        try (UpsertSinkWriter<RowData> writer =
                new UpsertSinkWriter<>(
                        sinkTablePath,
                        FLUSS_CLUSTER_EXTENSION.getClientConfig(),
                        FlinkConversions.toFlinkRowType(schema.getRowType()),
                        null,
                        context.getMailboxExecutor(),
                        new RowDataSerializationSchema(false, false),
                        null,
                        false)) {
            assertThatThrownBy(() -> writer.writeRow(OperationType.RETRACT, row(1)))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("sink.enable-retract");
        }
    }

    @Test
    void testRetractReportsBucketAndLogEndOffset() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("total", DataTypes.BIGINT(), AggFunctions.SUM())
                        .primaryKey("id")
                        .build();
        admin.createDatabase(sinkTablePath.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
        long tableId =
                createTable(
                        sinkTablePath,
                        TableDescriptor.builder()
                                .schema(schema)
                                .property("table.merge-engine", "aggregation")
                                .distributedBy(1)
                                .build());
        MockWriterInitContext context =
                new MockWriterInitContext(new InterceptingOperatorMetricGroup());
        Map<TableBucket, Long> reportedOffsets = new ConcurrentHashMap<>();
        try (UpsertSinkWriter<RowData> writer =
                new UpsertSinkWriter<>(
                        sinkTablePath,
                        FLUSS_CLUSTER_EXTENSION.getClientConfig(),
                        FlinkConversions.toFlinkRowType(schema.getRowType()),
                        null,
                        context.getMailboxExecutor(),
                        RowDataSerializationSchema.forRetract(),
                        reportedOffsets::put,
                        true)) {
            writer.initialize(context.metricGroup());
            writer.write(GenericRowData.ofKind(RowKind.DELETE, 1, 3L), new MockSinkWriterContext());
            writer.flush(false);
            long logEndOffset =
                    admin.listOffsets(
                                    sinkTablePath,
                                    Collections.singleton(0),
                                    new OffsetSpec.LatestSpec())
                            .all()
                            .get()
                            .get(0);
            assertThat(logEndOffset).isPositive();
            assertThat(reportedOffsets)
                    .containsExactlyEntriesOf(
                            Collections.singletonMap(new TableBucket(tableId, 0), logEndOffset));
        }
        try (Table table = conn.getTable(sinkTablePath)) {
            InternalRow result =
                    table.newLookup()
                            .createLookuper()
                            .lookup(GenericRow.of(1))
                            .get()
                            .getSingletonRow();
            assertThat(result).isNotNull();
            assertThat(result.getLong(1)).isEqualTo(-3L);
        }
    }

    @Test
    void testWriteExceptionWhenFlussUnavailable() throws Exception {
        testExceptionWhenFlussUnavailable(
                (writer, mailboxExecutor) -> {
                    // Flush client here to make sure last write is finished but not check
                    // exception.
                    writer.getTableWriter().flush();
                    assertThatThrownBy(
                                    () ->
                                            writer.write(
                                                    GenericRowData.of(
                                                            2, StringData.fromString("b")),
                                                    new MockSinkWriterContext()))
                            .hasRootCauseExactlyInstanceOf(NetworkException.class);
                });
    }

    @Test
    void testFlushExceptionWhenFlussUnavailable() throws Exception {
        testExceptionWhenFlussUnavailable(
                (writer, mailboxExecutor) -> {
                    // Flush SinkWriter here to make sure last write finish and also check
                    // exception.
                    assertThatThrownBy(() -> writer.flush(true))
                            .hasRootCauseExactlyInstanceOf(NetworkException.class);
                });
    }

    @Test
    void testCloseExceptionWhenFlussUnavailable() throws Exception {
        testExceptionWhenFlussUnavailable(
                (writer, mailboxExecutor) -> {
                    // Flush client here to make sure last write is finished but not check
                    // exception.
                    writer.getTableWriter().flush();
                    assertThatThrownBy(writer::close)
                            .hasRootCauseExactlyInstanceOf(NetworkException.class);
                });
    }

    @Test
    void testCloseReturnsPromptlyWhenFlussUnavailable() throws Exception {
        // Regression test for the sink blocking in close during failover: with pending records
        // that can never be sent (cluster down + infinite writer retries by default), a graceful
        // close would wait indefinitely. The sink must close the connection immediately instead.
        FlussClusterExtension flussClusterExtension = FlussClusterExtension.builder().build();
        try {
            flussClusterExtension.start();

            Configuration clientConfig = flussClusterExtension.getClientConfig();
            // keep the default infinite retries so that pending records are never given up,
            // which is exactly the situation that used to block close forever
            try (Connection connection = ConnectionFactory.createConnection(clientConfig);
                    Admin admin = connection.getAdmin()) {
                admin.createDatabase(
                                sinkTablePath.getDatabaseName(), DatabaseDescriptor.EMPTY, true)
                        .get();
                admin.createTable(sinkTablePath, TABLE_DESCRIPTOR, true).get();
                flussClusterExtension.waitUntilTableReady(sinkTablePath);
            }

            MockWriterInitContext mockWriterInitContext =
                    new MockWriterInitContext(new InterceptingOperatorMetricGroup());
            FlinkSinkWriter<RowData> writer =
                    createSinkWriter(clientConfig, mockWriterInitContext.getMailboxExecutor());
            writer.initialize(mockWriterInitContext.metricGroup());
            // make the cluster unavailable while a record is still pending in the writer
            flussClusterExtension.close();
            writer.write(
                    GenericRowData.of(1, StringData.fromString("a")), new MockSinkWriterContext());

            // close must return promptly instead of waiting for the pending record
            CompletableFuture<Void> closeFuture =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    writer.close();
                                } catch (Exception e) {
                                    // exceptions (e.g. pending record failures) are
                                    // acceptable; blocking is not
                                }
                            });
            assertThat(closeFuture).succeedsWithin(Duration.ofSeconds(30));
        } finally {
            flussClusterExtension.close();
        }
    }

    @Test
    void testMailBoxExceptionWhenFlussUnavailable() throws Exception {
        testExceptionWhenFlussUnavailable(
                (writer, mailboxExecutor) -> {
                    // Flush client here to make sure last write is finished but not check
                    // exception.
                    writer.getTableWriter().flush();
                    assertThatThrownBy(
                                    () -> {
                                        while (mailboxExecutor.tryYield()) {
                                            // execute all mails
                                        }
                                    })
                            .hasRootCauseExactlyInstanceOf(NetworkException.class);
                });
    }

    private void testExceptionWhenFlussUnavailable(
            BiConsumer<FlinkSinkWriter<RowData>, MailboxExecutor> actionAfterFlussUnavailable)
            throws Exception {
        FlussClusterExtension flussClusterExtension = FlussClusterExtension.builder().build();
        try {
            flussClusterExtension.start();

            // prepare table
            Configuration clientConfig = flussClusterExtension.getClientConfig();
            clientConfig.set(ConfigOptions.CLIENT_WRITER_RETRIES, 0);
            clientConfig.set(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE, false);
            try (Connection connection = ConnectionFactory.createConnection(clientConfig);
                    Admin admin = connection.getAdmin()) {
                admin.createDatabase(
                                sinkTablePath.getDatabaseName(), DatabaseDescriptor.EMPTY, true)
                        .get();
                admin.createTable(sinkTablePath, TABLE_DESCRIPTOR, true).get();
                flussClusterExtension.waitUntilTableReady(sinkTablePath);
            }

            MockWriterInitContext mockWriterInitContext =
                    new MockWriterInitContext(new InterceptingOperatorMetricGroup());
            // test fluss unavailable.
            try (FlinkSinkWriter<RowData> writer =
                    createSinkWriter(clientConfig, mockWriterInitContext.getMailboxExecutor())) {
                writer.initialize(mockWriterInitContext.metricGroup());
                flussClusterExtension.close();
                writer.write(
                        GenericRowData.of(1, StringData.fromString("a")),
                        new MockSinkWriterContext());
                actionAfterFlussUnavailable.accept(
                        writer, mockWriterInitContext.getMailboxExecutor());
            }
        } finally {
            flussClusterExtension.close();
        }
    }

    private FlinkSinkWriter<RowData> createSinkWriter(
            Configuration configuration, MailboxExecutor mailboxExecutor) throws Exception {
        RowType tableRowType =
                RowType.of(
                        new LogicalType[] {new IntType(), new CharType(10)},
                        new String[] {"id", "name"});
        RowDataSerializationSchema serializationSchema =
                new RowDataSerializationSchema(true, false);
        return new AppendSinkWriter<>(
                sinkTablePath, configuration, tableRowType, mailboxExecutor, serializationSchema);
    }

    static class MockSinkWriterContext implements SinkWriter.Context {
        @Override
        public long currentWatermark() {
            return 0;
        }

        @Override
        public Long timestamp() {
            return 0L;
        }
    }
}
