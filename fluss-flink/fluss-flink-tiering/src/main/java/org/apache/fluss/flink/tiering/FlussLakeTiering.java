/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.flink.tiering;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.provider.ConfigProviders;
import org.apache.fluss.flink.adapter.MultipleParameterToolAdapter;

import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.function.Function;

import static org.apache.flink.configuration.RestartStrategyOptions.RestartStrategyType.EXPONENTIAL_DELAY;
import static org.apache.flink.runtime.executiongraph.failover.FailoverStrategyFactoryLoader.FULL_RESTART_STRATEGY_NAME;
import static org.apache.fluss.flink.tiering.source.TieringSourceOptions.DATA_LAKE_CONFIG_PREFIX;
import static org.apache.fluss.utils.PropertiesUtils.extractAndRemovePrefix;
import static org.apache.fluss.utils.PropertiesUtils.extractPrefix;

/**
 * The entrypoint logic for building and launching a Fluss-to-Lake (e.g., Paimon) data tiering job.
 *
 * <p>This class is responsible for parsing configuration parameters, initializing the Flink
 * execution environment, and coordinating the construction of the tiering pipeline.
 *
 * <p>Deployments can customize the Flink execution environment, configurations and job builder
 * through the {@link LakeTieringDecoratorPlugin} SPI.
 */
public class FlussLakeTiering {

    static final String FLUSS_CONF_PREFIX = "fluss.";
    static final String LAKE_TIERING_CONFIG_PREFIX = "lake.tiering.";

    protected final StreamExecutionEnvironment execEnv;
    protected final String dataLake;
    protected final Configuration flussConfig;
    protected final Configuration lakeConfig;
    protected final Configuration lakeTieringConfig;

    public FlussLakeTiering(String[] args) {
        this(
                MultipleParameterToolAdapter.fromArgs(args).toMap(),
                new org.apache.flink.configuration.Configuration(),
                StreamExecutionEnvironment::getExecutionEnvironment);
    }

    /**
     * Creates a tiering job from the given parameters, obtaining the execution environment from the
     * given factory. The failover and restart strategy are set on the given Flink configuration
     * before it is passed to the factory.
     *
     * @param params the raw tiering parameters; config provider markers are resolved here, and the
     *     given map is not modified
     * @param flinkConfig the Flink configuration, modified in place
     * @param envFactory creates the execution environment from the Flink configuration
     */
    FlussLakeTiering(
            Map<String, String> params,
            org.apache.flink.configuration.Configuration flinkConfig,
            Function<org.apache.flink.configuration.Configuration, StreamExecutionEnvironment>
                    envFactory) {
        Map<String, String> paramsMap = resolveConfigProviders(params);

        // extract fluss config
        Map<String, String> flussConfigMap = extractAndRemovePrefix(paramsMap, FLUSS_CONF_PREFIX);
        // we need to get bootstrap.servers
        String bootstrapServers = flussConfigMap.get(ConfigOptions.BOOTSTRAP_SERVERS.key());
        if (bootstrapServers == null) {
            throw new IllegalArgumentException(
                    String.format(
                            "The bootstrap server to fluss is not configured, please configure %s",
                            FLUSS_CONF_PREFIX + ConfigOptions.BOOTSTRAP_SERVERS.key()));
        }
        this.flussConfig = Configuration.fromMap(flussConfigMap);

        dataLake = paramsMap.get(ConfigOptions.DATALAKE_FORMAT.key());
        if (dataLake == null) {
            throw new IllegalArgumentException(
                    ConfigOptions.DATALAKE_FORMAT.key() + " is not configured");
        }

        // extract lake config
        Map<String, String> lakeConfigMap =
                extractAndRemovePrefix(
                        paramsMap, String.format("%s%s.", DATA_LAKE_CONFIG_PREFIX, dataLake));
        this.lakeConfig = Configuration.fromMap(lakeConfigMap);

        // extract tiering service config
        Map<String, String> lakeTieringConfigMap =
                extractPrefix(paramsMap, LAKE_TIERING_CONFIG_PREFIX);
        this.lakeTieringConfig = Configuration.fromMap(lakeTieringConfigMap);

        // now, we must use full restart strategy if any task is failed,
        // since committer is stateless, if tiering committer is failover, committer
        // will lost the collected committable, and will never collect all committable to do commit
        // todo: support region failover
        flinkConfig.set(JobManagerOptions.EXECUTION_FAILOVER_STRATEGY, FULL_RESTART_STRATEGY_NAME);
        // Configure restart strategy: the tiering job is completely stateless (offsets are
        // persisted in Fluss Server's LakeSnapshot, not in Flink checkpoint state), so it is
        // safe to restart indefinitely on failure. Without this, Flink defaults to "no-restart"
        // when checkpoint is not enabled, causing the job to fail permanently on any exception.
        flinkConfig.set(RestartStrategyOptions.RESTART_STRATEGY, EXPONENTIAL_DELAY.getMainValue());

        execEnv = envFactory.apply(flinkConfig);
    }

    /** Resolves {@code ${provider:...}} markers in all parameters before prefix extraction. */
    private static Map<String, String> resolveConfigProviders(Map<String, String> paramsMap) {
        Configuration params = Configuration.fromMap(paramsMap);
        ConfigProviders.resolve(params);
        return new HashMap<>(params.toMap());
    }

    /** Submits the tiering job after applying the configured decorators. */
    protected void run() throws Exception {
        submit();
    }

    /**
     * Applies the decorator plugins, builds the tiering job and submits it without waiting for its
     * completion.
     *
     * @return the {@link JobClient} of the submitted tiering job
     */
    JobClient submit() throws Exception {
        // Load and apply all available decorator plugins
        loadAndApplyDecoratorPlugins();

        // build and run lake tiering job
        JobClient jobClient =
                LakeTieringJobBuilder.newBuilder(
                                execEnv, flussConfig, lakeConfig, lakeTieringConfig, dataLake)
                        .build();

        System.out.printf(
                "Starting data tiering service from Fluss to %s, jobId is %s.....%n",
                dataLake, jobClient.getJobID());
        return jobClient;
    }

    LakeTieringJobBuilder createJobBuilder() {
        List<LakeTieringDecorator> decorators = loadDecorators();
        for (LakeTieringDecorator decorator : decorators) {
            decorator.decorate(execEnv, flussConfig, lakeConfig, lakeTieringConfig, dataLake);
        }

        LakeTieringJobBuilder builder =
                LakeTieringJobBuilder.newBuilder(
                        execEnv, flussConfig, lakeConfig, lakeTieringConfig, dataLake);
        for (LakeTieringDecorator decorator : decorators) {
            decorator.customizeJobBuilder(builder, dataLake);
        }
        return builder;
    }

    private static List<LakeTieringDecorator> loadDecorators() {
        List<LakeTieringDecorator> decorators = new ArrayList<>();
        ServiceLoader<LakeTieringDecoratorPlugin> serviceLoader =
                ServiceLoader.load(
                        LakeTieringDecoratorPlugin.class,
                        LakeTieringDecoratorPlugin.class.getClassLoader());
        for (LakeTieringDecoratorPlugin plugin : serviceLoader) {
            String identifier = plugin.identifier();
            System.out.printf(
                    "Applying LakeTieringDecoratorPlugin with identifier: %s%n", identifier);
            decorators.add(plugin.createLakeTieringDecorator());
        }
        return decorators;
    }
}
