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

package org.apache.fluss.flink.sink;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.StatisticsColumnsConfig;
import org.apache.fluss.flink.adapter.SinkAdapter;
import org.apache.fluss.flink.sink.serializer.FlussSerializationSchema;
import org.apache.fluss.flink.sink.shuffle.DataStatisticsOperatorFactory;
import org.apache.fluss.flink.sink.shuffle.DistributionMode;
import org.apache.fluss.flink.sink.shuffle.PartitionShuffleKeyExtractor;
import org.apache.fluss.flink.sink.shuffle.RangeShuffleKeyExtractor;
import org.apache.fluss.flink.sink.shuffle.ShuffleKeyExtractor;
import org.apache.fluss.flink.sink.shuffle.StatisticsOrRecord;
import org.apache.fluss.flink.sink.shuffle.StatisticsOrRecordChannelComputer;
import org.apache.fluss.flink.sink.shuffle.StatisticsOrRecordTypeInformation;
import org.apache.fluss.flink.sink.undo.ProducerOffsetReporter;
import org.apache.fluss.flink.sink.undo.UndoRecoveryOperatorFactory;
import org.apache.fluss.flink.sink.writer.AppendSinkWriter;
import org.apache.fluss.flink.sink.writer.FlinkSinkWriter;
import org.apache.fluss.flink.sink.writer.UpsertSinkWriter;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.TablePath;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.streaming.api.connector.sink2.SupportsPreWriteTopology;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.transformations.WithBoundedness;
import org.apache.flink.table.connector.sink.DataStreamSinkProvider;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.List;

import static org.apache.fluss.flink.sink.FlinkStreamPartitioner.partition;
import static org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils.validateDistributionModeForUndoRecovery;
import static org.apache.fluss.flink.utils.FlinkConversions.toFlussRowType;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Flink sink for Fluss.
 *
 * <p>State management for undo recovery is handled by {@code UndoRecoveryOperator} which is added
 * as part of the pre-write topology by {@link UpsertSinkWriterBuilder}, so this sink does not
 * implement StatefulSink or SupportsWriterState.
 */
class FlinkSink<InputT> extends SinkAdapter<InputT> {

    private static final long serialVersionUID = 1L;

    protected final SinkWriterBuilder<? extends FlinkSinkWriter<InputT>, InputT> builder;
    private final TablePath tablePath;

    FlinkSink(
            SinkWriterBuilder<? extends FlinkSinkWriter<InputT>, InputT> builder,
            TablePath tablePath) {
        this.builder = builder;
        this.tablePath = tablePath;
    }

    @Override
    protected SinkWriter<InputT> createWriter(
            MailboxExecutor mailboxExecutor, SinkWriterMetricGroup metricGroup, int subtaskIndex) {
        FlinkSinkWriter<InputT> flinkSinkWriter =
                builder.createWriter(mailboxExecutor, subtaskIndex);
        flinkSinkWriter.initialize(metricGroup);
        return flinkSinkWriter;
    }

    /**
     * {@link FlinkSink} serves as the SQL connector. Since we uses {@link DataStreamSinkProvider}
     * (rather than {@link SinkV2Provider}), it does not automatically recognize or invoke the
     * {@link SupportsPreWriteTopology} interface. Therefore, the pre-write topology must be added
     * manually here.
     *
     * <p>In contrast, {@link FlussSink} is used directly as a DataStream connector, Flink's runtime
     * explicitly checks for the {@link SupportsPreWriteTopology} interface and automatically
     * incorporates the pre-write topology if present. To support this path, the {@link
     * SupportsPreWriteTopology} implementation resides in {@link FlussSink}.
     */
    public DataStreamSink<InputT> apply(DataStream<InputT> input) {
        DataStream<InputT> stream = builder.addPreWriteTopology(input);
        return stream.sinkTo(this)
                .name("Sink(" + tablePath + ")")
                .setParallelism(stream.getParallelism());
    }

    @Internal
    interface SinkWriterBuilder<W extends FlinkSinkWriter<InputT>, InputT> extends Serializable {
        W createWriter(MailboxExecutor mailboxExecutor, int subtaskIndex);

        DataStream<InputT> addPreWriteTopology(DataStream<InputT> input);
    }

    @Internal
    static class AppendSinkWriterBuilder<InputT>
            implements SinkWriterBuilder<AppendSinkWriter<InputT>, InputT> {

        private static final long serialVersionUID = 1L;

        private final TablePath tablePath;
        private final Configuration flussConfig;
        private final RowType tableRowType;
        private final int numBucket;
        private final List<String> bucketKeys;
        private final List<String> partitionKeys;
        private final @Nullable DataLakeFormat lakeFormat;
        private final DistributionMode distributionMode;
        @Nullable private final RangeShuffleKeyExtractor rangeKeyExtractor;
        private final FlussSerializationSchema<InputT> flussSerializationSchema;

        public AppendSinkWriterBuilder(
                TablePath tablePath,
                Configuration flussConfig,
                RowType tableRowType,
                int numBucket,
                List<String> bucketKeys,
                List<String> partitionKeys,
                @Nullable DataLakeFormat lakeFormat,
                DistributionMode distributionMode,
                StatisticsColumnsConfig statisticsColumns,
                @Nullable String rangeDistributionColumns,
                FlussSerializationSchema<InputT> flussSerializationSchema) {
            this.tablePath = tablePath;
            this.flussConfig = flussConfig;
            this.tableRowType = tableRowType;
            this.numBucket = numBucket;
            this.bucketKeys = bucketKeys;
            this.partitionKeys = partitionKeys;
            this.lakeFormat = lakeFormat;
            this.distributionMode = distributionMode;
            this.rangeKeyExtractor =
                    distributionMode == DistributionMode.RANGE_DYNAMIC
                            ? RangeShuffleKeyExtractor.create(
                                    toFlussRowType(tableRowType),
                                    partitionKeys,
                                    statisticsColumns,
                                    rangeDistributionColumns)
                            : null;
            this.flussSerializationSchema = flussSerializationSchema;
        }

        @Override
        public AppendSinkWriter<InputT> createWriter(
                MailboxExecutor mailboxExecutor, int subtaskIndex) {
            return new AppendSinkWriter<>(
                    tablePath,
                    flussConfig,
                    tableRowType,
                    mailboxExecutor,
                    flussSerializationSchema);
        }

        @Override
        public DataStream<InputT> addPreWriteTopology(DataStream<InputT> input) {
            switch (distributionMode) {
                case NONE:
                    return input;
                case AUTO:
                    // if bucket keys are not empty, use BUCKET as default. Otherwise, use NONE.
                    return bucketKeys.isEmpty() ? input : bucketShuffle(input);
                case BUCKET:
                    if (!bucketKeys.isEmpty()) {
                        return bucketShuffle(input);
                    }
                    throw new UnsupportedOperationException(
                            "BUCKET mode is only supported for log tables with bucket keys");
                case BUCKET_BALANCE:
                    if (!bucketKeys.isEmpty()) {
                        return bucketBalanceShuffle(input);
                    }
                    throw new UnsupportedOperationException(
                            "BUCKET_BALANCE mode is only supported for log tables with bucket keys");
                case PARTITION_DYNAMIC:
                    if (partitionKeys.isEmpty()) {
                        throw new UnsupportedOperationException(
                                "PARTITION_DYNAMIC is only supported for partitioned tables");
                    }

                    return dynamicShuffle(
                            input,
                            new PartitionShuffleKeyExtractor(
                                    toFlussRowType(tableRowType), partitionKeys));
                case RANGE_DYNAMIC:
                    return dynamicShuffle(input, rangeKeyExtractor);

                default:
                    throw new UnsupportedOperationException(
                            "Unsupported distribution mode: " + distributionMode);
            }
        }

        private <K> DataStream<InputT> dynamicShuffle(
                DataStream<InputT> input, ShuffleKeyExtractor<K> keyExtractor) {
            TypeInformation<StatisticsOrRecord<InputT, K>> outputType =
                    new StatisticsOrRecordTypeInformation<>(
                            input.getType(), keyExtractor.createSerializer());
            SingleOutputStreamOperator<StatisticsOrRecord<InputT, K>> shuffleStream;
            if (keyExtractor.isRange() && !canCollectRangeStatistics(input)) {
                // Without checkpoints the statistics would never be exchanged or cleared.
                shuffleStream = input.map(StatisticsOrRecord::fromRecord, outputType);
            } else {
                shuffleStream =
                        input.transform(
                                "Collect Statistics",
                                outputType,
                                new DataStatisticsOperatorFactory<>(
                                        toFlussRowType(tableRowType),
                                        keyExtractor,
                                        flussSerializationSchema));
            }
            // Match the input parallelism so the statistics operator can be chained.
            shuffleStream.setParallelism(input.getParallelism());

            return partition(
                            shuffleStream,
                            new StatisticsOrRecordChannelComputer<>(
                                    toFlussRowType(tableRowType),
                                    bucketKeys,
                                    keyExtractor,
                                    numBucket,
                                    lakeFormat,
                                    flussSerializationSchema),
                            input.getParallelism())
                    .flatMap(
                            (FlatMapFunction<StatisticsOrRecord<InputT, K>, InputT>)
                                    (statisticsOrRecord, out) -> {
                                        if (statisticsOrRecord.isRecord()) {
                                            out.collect(statisticsOrRecord.record());
                                        }
                                    })
                    .name("Strip Statistics")
                    .setParallelism(input.getParallelism())
                    .returns(input.getType());
        }

        private static boolean canCollectRangeStatistics(DataStream<?> input) {
            StreamExecutionEnvironment env = input.getExecutionEnvironment();
            if (!env.getCheckpointConfig().isCheckpointingEnabled()) {
                return false;
            }
            // Flink disables checkpoints for batch execution even if an interval is configured.
            RuntimeExecutionMode mode = env.getConfiguration().get(ExecutionOptions.RUNTIME_MODE);
            if (mode == RuntimeExecutionMode.AUTOMATIC) {
                return input.getTransformation().getTransitivePredecessors().stream()
                        .filter(WithBoundedness.class::isInstance)
                        .map(WithBoundedness.class::cast)
                        .anyMatch(source -> source.getBoundedness() != Boundedness.BOUNDED);
            }
            return mode == RuntimeExecutionMode.STREAMING;
        }

        private DataStream<InputT> bucketShuffle(DataStream<InputT> input) {
            return partition(
                    input,
                    new FlinkRowDataChannelComputer<>(
                            toFlussRowType(tableRowType),
                            bucketKeys,
                            partitionKeys,
                            lakeFormat,
                            numBucket,
                            flussSerializationSchema),
                    input.getParallelism());
        }

        private DataStream<InputT> bucketBalanceShuffle(DataStream<InputT> input) {
            return partition(
                    input,
                    new BucketBalanceChannelComputer<>(
                            toFlussRowType(tableRowType),
                            bucketKeys,
                            lakeFormat,
                            numBucket,
                            flussSerializationSchema),
                    input.getParallelism());
        }
    }

    @Internal
    static class UpsertSinkWriterBuilder<InputT>
            implements SinkWriterBuilder<UpsertSinkWriter<InputT>, InputT> {

        private static final long serialVersionUID = 1L;

        private final TablePath tablePath;
        private final Configuration flussConfig;
        private final RowType tableRowType;
        private final @Nullable int[] targetColumnIndexes;
        private final int numBucket;
        private final List<String> bucketKeys;
        private final List<String> partitionKeys;
        private final @Nullable DataLakeFormat lakeFormat;
        private final DistributionMode distributionMode;
        private final FlussSerializationSchema<InputT> flussSerializationSchema;
        private final boolean enableUndoRecovery;
        @Nullable private final String producerId;
        private final boolean retractEnabled;

        /**
         * Optional factory for reporting offsets to the upstream UndoRecoveryOperator.
         *
         * <p>This is set internally by {@link #addPreWriteTopology} when UndoRecoveryOperator is
         * added to the pipeline. An independently serialized copy creates a reporter bound to the
         * runtime Sink Writer subtask.
         *
         * <p>The factory keeps its reporter group ID private; callers only provide the runtime
         * subtask index.
         */
        @Nullable private UndoRecoveryOperatorFactory<InputT> undoRecoveryOperatorFactory;

        UpsertSinkWriterBuilder(
                TablePath tablePath,
                Configuration flussConfig,
                RowType tableRowType,
                @Nullable int[] targetColumnIndexes,
                int numBucket,
                List<String> bucketKeys,
                List<String> partitionKeys,
                @Nullable DataLakeFormat lakeFormat,
                DistributionMode distributionMode,
                FlussSerializationSchema<InputT> flussSerializationSchema,
                boolean enableUndoRecovery,
                @Nullable String producerId,
                boolean retractEnabled) {
            this.tablePath = tablePath;
            this.flussConfig = flussConfig;
            this.tableRowType = tableRowType;
            this.targetColumnIndexes = targetColumnIndexes;
            this.numBucket = numBucket;
            this.bucketKeys = bucketKeys;
            this.partitionKeys = partitionKeys;
            this.lakeFormat = lakeFormat;
            this.distributionMode = distributionMode;
            this.flussSerializationSchema = flussSerializationSchema;
            this.enableUndoRecovery = enableUndoRecovery;
            this.producerId = producerId;
            this.retractEnabled = retractEnabled;
        }

        @Override
        public UpsertSinkWriter<InputT> createWriter(
                MailboxExecutor mailboxExecutor, int subtaskIndex) {
            checkState(
                    !enableUndoRecovery || undoRecoveryOperatorFactory != null,
                    "Undo Recovery operator factory must be initialized before creating an upsert sink writer with Undo Recovery enabled");
            ProducerOffsetReporter offsetReporter =
                    undoRecoveryOperatorFactory == null
                            ? null
                            : undoRecoveryOperatorFactory.createProducerOffsetReporter(
                                    subtaskIndex);
            return new UpsertSinkWriter<>(
                    tablePath,
                    flussConfig,
                    tableRowType,
                    targetColumnIndexes,
                    mailboxExecutor,
                    flussSerializationSchema,
                    offsetReporter,
                    retractEnabled);
        }

        @Override
        public DataStream<InputT> addPreWriteTopology(DataStream<InputT> input) {
            // Defense in depth: the entry points (FlinkTableFactory and FlussSinkBuilder)
            // validate the distribution mode via validateDistributionModeForMergeEngine before
            // constructing this builder, but the builder can also be constructed directly, so
            // re-validate the Undo Recovery constraint here.
            validateDistributionModeForUndoRecovery(enableUndoRecovery, distributionMode);
            DataStream<InputT> stream;
            switch (distributionMode) {
                case NONE:
                    stream = input;
                    break;
                case AUTO:
                case BUCKET:
                    stream =
                            partition(
                                    input,
                                    new FlinkRowDataChannelComputer<>(
                                            toFlussRowType(tableRowType),
                                            bucketKeys,
                                            partitionKeys,
                                            lakeFormat,
                                            numBucket,
                                            flussSerializationSchema),
                                    input.getParallelism());
                    break;
                case BUCKET_BALANCE:
                    stream =
                            partition(
                                    input,
                                    new BucketBalanceChannelComputer<>(
                                            toFlussRowType(tableRowType),
                                            bucketKeys,
                                            lakeFormat,
                                            numBucket,
                                            flussSerializationSchema),
                                    input.getParallelism());
                    break;
                case RANGE_DYNAMIC:
                    throw new UnsupportedOperationException(
                            "RANGE_DYNAMIC is only supported for log tables.");
                default:
                    throw new UnsupportedOperationException(
                            String.format(
                                    "Unsupported distribution mode: %s for primary key table",
                                    distributionMode));
            }

            // Add UndoRecoveryOperator for aggregation tables
            if (enableUndoRecovery) {
                checkState(
                        undoRecoveryOperatorFactory == null,
                        "A Fluss sink with Undo Recovery cannot be added to multiple topologies");
                UndoRecoveryOperatorFactory<InputT> operatorFactory =
                        new UndoRecoveryOperatorFactory<>(
                                tablePath,
                                flussConfig,
                                toFlussRowType(tableRowType),
                                targetColumnIndexes,
                                numBucket,
                                !partitionKeys.isEmpty(),
                                producerId);

                stream =
                        stream.transform(
                                        "UndoRecovery(" + tablePath + ")",
                                        stream.getType(),
                                        operatorFactory)
                                .setParallelism(stream.getParallelism());

                undoRecoveryOperatorFactory = operatorFactory;
            }

            return stream;
        }
    }
}
