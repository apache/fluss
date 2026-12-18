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

import org.apache.flink.metrics.MetricGroup;

import java.io.Serializable;

/**
 * Registers additional Flink metrics once per tiering source reader, before the reader creates any
 * lake writers.
 *
 * <p>All registrars share the reader's metric group. Use a distinct subgroup to avoid conflicts
 * with built-in metrics and other registrars.
 *
 * <p>Flink serializes the registrar with the source. Look up storage clients on the TaskManager to
 * avoid capturing live clients when building the job.
 *
 * <p>If readers share a storage client, they may report the same client-wide counters. Include each
 * client's counters only once when aggregating across readers.
 *
 * @since 1.1
 */
@PublicEvolving
@FunctionalInterface
public interface TieringReaderMetricsRegistrar extends Serializable {

    /**
     * Registers metrics under the reader's {@code fluss.tieringService} group. Flink owns the group
     * and removes its metrics when the operator closes.
     *
     * @param metricGroup the same group that contains {@code readBytes} and {@code
     *     readBytesPerSecond}
     */
    void register(MetricGroup metricGroup);
}
