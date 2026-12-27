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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.tiering.TieringReaderMetricsRegistrar;
import org.apache.fluss.flink.tiering.source.enumerator.TieringSourceEnumerator;
import org.apache.fluss.flink.tiering.source.metrics.TieringMetrics;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.flink.tiering.source.split.TieringSplitSerializer;
import org.apache.fluss.flink.tiering.source.state.TieringSourceEnumeratorState;
import org.apache.fluss.flink.tiering.source.state.TieringSourceEnumeratorStateSerializer;
import org.apache.fluss.lake.lakestorage.LakeStorage;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.shaded.guava32.com.google.common.hash.HashFunction;
import org.apache.fluss.shaded.guava32.com.google.common.hash.Hasher;
import org.apache.fluss.shaded.guava32.com.google.common.hash.Hashing;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.synchronization.FutureCompletingBlockingQueue;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.streaming.api.graph.StreamGraphHasherV2;
import org.apache.flink.util.function.SerializableSupplier;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.config.ConfigOptions.CLIENT_IO_TMP_DIR;
import static org.apache.fluss.flink.tiering.source.TieringSourceOptions.POLL_TIERING_TABLE_INTERVAL;
import static org.apache.fluss.flink.tiering.source.TieringSplitReader.DEFAULT_POLL_TIMEOUT;
import static org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils.getClientScannerIoTmpDir;
import static org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils.getLakeTieringIoTmpDirs;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * The flink source implementation for tiering data from Fluss to downstream lake.
 *
 * @param <WriteResult> the type of write lake result.
 */
public class TieringSource<WriteResult>
        implements Source<
                TableBucketWriteResult<WriteResult>,
                FlinkTieringSplit,
                TieringSourceEnumeratorState> {

    public static final String TIERING_SOURCE_TRANSFORMATION_UID =
            "$$fluss_tiering_source_operator$$";
    public static final OperatorID TIERING_SOURCE_OPERATOR_UID =
            new OperatorID(generateOperatorHash());

    private final Configuration flussConf;
    private final Configuration lakeTieringConfig;
    private final LakeTieringFactory<WriteResult, ?> lakeTieringFactory;
    private final SerializableSupplier<LakeStorage> lakeStorage;
    private final long pollTieringTableIntervalMs;
    private final List<TieringReaderMetricsRegistrar> readerMetricsRegistrars;

    private TieringSource(Builder<WriteResult> builder) {
        this.flussConf = builder.flussConf;
        this.lakeTieringConfig = builder.lakeTieringConfig;
        this.lakeTieringFactory = builder.lakeTieringFactory;
        this.lakeStorage = builder.lakeStorage;
        this.pollTieringTableIntervalMs = builder.pollTieringTableIntervalMs;
        this.readerMetricsRegistrars = new ArrayList<>(builder.readerMetricsRegistrars);
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.CONTINUOUS_UNBOUNDED;
    }

    @Override
    public SplitEnumerator<FlinkTieringSplit, TieringSourceEnumeratorState> createEnumerator(
            SplitEnumeratorContext<FlinkTieringSplit> splitEnumeratorContext) {
        return new TieringSourceEnumerator(
                flussConf,
                lakeTieringConfig,
                splitEnumeratorContext,
                lakeTieringFactory,
                lakeStorage.get(),
                pollTieringTableIntervalMs);
    }

    @Override
    public SplitEnumerator<FlinkTieringSplit, TieringSourceEnumeratorState> restoreEnumerator(
            SplitEnumeratorContext<FlinkTieringSplit> splitEnumeratorContext,
            TieringSourceEnumeratorState tieringSourceEnumeratorState) {
        // stateless operator
        return new TieringSourceEnumerator(
                flussConf,
                lakeTieringConfig,
                splitEnumeratorContext,
                lakeTieringFactory,
                lakeStorage.get(),
                pollTieringTableIntervalMs);
    }

    @Override
    public SimpleVersionedSerializer<FlinkTieringSplit> getSplitSerializer() {
        return TieringSplitSerializer.INSTANCE;
    }

    @Override
    public SimpleVersionedSerializer<TieringSourceEnumeratorState>
            getEnumeratorCheckpointSerializer() {
        return TieringSourceEnumeratorStateSerializer.INSTANCE;
    }

    @Override
    public SourceReader<TableBucketWriteResult<WriteResult>, FlinkTieringSplit> createReader(
            SourceReaderContext sourceReaderContext) {
        FutureCompletingBlockingQueue<RecordsWithSplitIds<TableBucketWriteResult<WriteResult>>>
                elementsQueue = new FutureCompletingBlockingQueue<>();
        Configuration readerConf = new Configuration(flussConf);
        readerConf.set(
                CLIENT_IO_TMP_DIR,
                getClientScannerIoTmpDir(readerConf, sourceReaderContext.getConfiguration()));
        TieringMetrics tieringMetrics = new TieringMetrics(sourceReaderContext.metricGroup());
        for (TieringReaderMetricsRegistrar registrar : readerMetricsRegistrars) {
            registrar.register(tieringMetrics.getMetricGroup());
        }
        Connection connection = ConnectionFactory.createConnection(readerConf);
        return new TieringSourceReader<>(
                elementsQueue,
                sourceReaderContext,
                connection,
                lakeTieringFactory,
                lakeStorage.get(),
                tieringMetrics,
                DEFAULT_POLL_TIMEOUT,
                getLakeTieringIoTmpDirs(lakeTieringConfig, sourceReaderContext.getConfiguration()));
    }

    /** This follows the operator uid hash generation logic of flink {@link StreamGraphHasherV2}. */
    private static byte[] generateOperatorHash() {
        final HashFunction hashFunction = Hashing.murmur3_128(0);
        Hasher hasher = hashFunction.newHasher();
        hasher.putString(TIERING_SOURCE_TRANSFORMATION_UID, StandardCharsets.UTF_8);
        return hasher.hash().asBytes();
    }

    /** Builder for {@link TieringSource}. */
    public static class Builder<WriteResult> {

        private final Configuration flussConf;
        private final Configuration lakeTieringConfig;
        private final LakeTieringFactory<WriteResult, ?> lakeTieringFactory;
        private final List<TieringReaderMetricsRegistrar> readerMetricsRegistrars =
                new ArrayList<>();
        private SerializableSupplier<LakeStorage> lakeStorage = () -> null;
        private long pollTieringTableIntervalMs =
                POLL_TIERING_TABLE_INTERVAL.defaultValue().toMillis();

        public Builder(
                Configuration flussConf,
                Configuration lakeTieringConfig,
                LakeTieringFactory<WriteResult, ?> lakeTieringFactory) {
            this.flussConf = flussConf;
            this.lakeTieringConfig = lakeTieringConfig;
            this.lakeTieringFactory = lakeTieringFactory;
        }

        /** Supplies the storage for reading compacted lake files in the task JVM. */
        public Builder<WriteResult> withLakeStorage(SerializableSupplier<LakeStorage> lakeStorage) {
            this.lakeStorage = lakeStorage;
            return this;
        }

        public Builder<WriteResult> withPollTieringTableIntervalMs(long pollTieringTableInterval) {
            this.pollTieringTableIntervalMs = pollTieringTableInterval;
            return this;
        }

        /** Adds a registrar invoked when each source reader is created. */
        public Builder<WriteResult> addReaderMetricsRegistrar(
                TieringReaderMetricsRegistrar registrar) {
            readerMetricsRegistrars.add(checkNotNull(registrar));
            return this;
        }

        /** Builds the tiering source. */
        public TieringSource<WriteResult> build() {
            return new TieringSource<>(this);
        }
    }
}
