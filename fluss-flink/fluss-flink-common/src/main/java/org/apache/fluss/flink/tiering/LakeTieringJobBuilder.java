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

package org.apache.fluss.flink.tiering;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.tiering.committer.CommittableMessageTypeInfo;
import org.apache.fluss.flink.tiering.committer.TieringCommitOperatorFactory;
import org.apache.fluss.flink.tiering.source.TableBucketWriteResultTypeInfo;
import org.apache.fluss.flink.tiering.source.TieringSource;
import org.apache.fluss.lake.lakestorage.LakeStorage;
import org.apache.fluss.lake.lakestorage.LakeStoragePlugin;
import org.apache.fluss.lake.lakestorage.LakeStoragePluginSetUp;
import org.apache.fluss.lake.writer.LakeTieringFactory;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.config.ConfigOptions.CLIENT_SCANNER_LOG_READ_PREFERENCE;
import static org.apache.fluss.flink.tiering.source.TieringSource.TIERING_SOURCE_TRANSFORMATION_UID;
import static org.apache.fluss.flink.tiering.source.TieringSourceOptions.POLL_TIERING_TABLE_INTERVAL;
import static org.apache.fluss.rpc.protocol.FetchLogReadPreference.REMOTE_FIRST;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** The builder to build Flink lake tiering job. */
public class LakeTieringJobBuilder {

    private static final String DEFAULT_TIERING_SERVICE_JOB_NAME = "Fluss Lake Tiering Service";

    private final StreamExecutionEnvironment env;
    private final Configuration flussConfig;
    private final Configuration dataLakeConfig;
    private final Configuration lakeTieringConfig;
    private final String dataLakeFormat;

    private final List<TieringReaderMetricsRegistrar> readerMetricsRegistrars = new ArrayList<>();

    private LakeTieringJobBuilder(
            StreamExecutionEnvironment env,
            Configuration flussConfig,
            Configuration dataLakeConfig,
            Configuration lakeTieringConfig,
            String dataLakeFormat) {
        this.env = checkNotNull(env);
        this.flussConfig = checkNotNull(flussConfig);
        this.dataLakeConfig = checkNotNull(dataLakeConfig);
        this.lakeTieringConfig = checkNotNull(lakeTieringConfig);
        this.dataLakeFormat = checkNotNull(dataLakeFormat);
    }

    public static LakeTieringJobBuilder newBuilder(
            StreamExecutionEnvironment env,
            Configuration flussConfig,
            Configuration dataLakeConfig,
            Configuration lakeTieringConfig,
            String dataLakeFormat) {
        return new LakeTieringJobBuilder(
                env, flussConfig, dataLakeConfig, lakeTieringConfig, dataLakeFormat);
    }

    /**
     * Adds a callback to register metrics under each reader's {@code fluss.tieringService} metric
     * group. Each callback runs once per reader. If registration throws, reader initialization
     * fails.
     *
     * @since 1.1
     */
    @PublicEvolving
    public LakeTieringJobBuilder addReaderMetricsRegistrar(
            TieringReaderMetricsRegistrar registrar) {
        readerMetricsRegistrars.add(checkNotNull(registrar));
        return this;
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    public JobClient build() throws Exception {
        // get the lake storage plugin
        LakeStoragePlugin lakeStoragePlugin =
                LakeStoragePluginSetUp.fromDataLakeFormat(dataLakeFormat, null);
        // create lake storage from configurations
        LakeStorage lakeStorage = checkNotNull(lakeStoragePlugin).createLakeStorage(dataLakeConfig);

        LakeTieringFactory lakeTieringFactory = lakeStorage.createLakeTieringFactory();

        // tiering prefers remote-first fetch to offload reads from tablet servers,
        // unless users explicitly configure the read preference
        if (!flussConfig.contains(CLIENT_SCANNER_LOG_READ_PREFERENCE)) {
            flussConfig.set(CLIENT_SCANNER_LOG_READ_PREFERENCE, REMOTE_FIRST);
        }

        // build tiering source
        String format = dataLakeFormat;
        Configuration config = dataLakeConfig;
        TieringSource.Builder<?> tieringSourceBuilder =
                new TieringSource.Builder<>(
                        flussConfig,
                        lakeTieringConfig,
                        lakeTieringFactory,
                        () ->
                                LakeStoragePluginSetUp.fromDataLakeFormat(format, null)
                                        .createLakeStorage(config));
        readerMetricsRegistrars.forEach(tieringSourceBuilder::addReaderMetricsRegistrar);
        if (flussConfig.get(POLL_TIERING_TABLE_INTERVAL) != null) {
            tieringSourceBuilder.withPollTieringTableIntervalMs(
                    flussConfig.get(POLL_TIERING_TABLE_INTERVAL).toMillis());
        }

        TieringSource<?> tieringSource = tieringSourceBuilder.build();
        DataStreamSource<?> source =
                env.fromSource(
                        tieringSource,
                        WatermarkStrategy.noWatermarks(),
                        "TieringSource",
                        TableBucketWriteResultTypeInfo.of(
                                () -> lakeTieringFactory.getWriteResultSerializer()));

        source.getTransformation().setUid(TIERING_SOURCE_TRANSFORMATION_UID);

        source.transform(
                        "TieringCommitter",
                        CommittableMessageTypeInfo.of(
                                () -> lakeTieringFactory.getCommittableSerializer()),
                        new TieringCommitOperatorFactory(
                                flussConfig, lakeTieringConfig, lakeTieringFactory))
                .setParallelism(1)
                .setMaxParallelism(1)
                // disable chaining with the tiering source
                .startNewChain()
                .sinkTo(new DiscardingSink())
                .name("end")
                .setParallelism(1);
        String jobName =
                env.getConfiguration()
                        .getOptional(PipelineOptions.NAME)
                        .orElse(DEFAULT_TIERING_SERVICE_JOB_NAME + " - " + dataLakeFormat);

        return env.executeAsync(jobName);
    }
}
