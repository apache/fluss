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

package org.apache.fluss.config;

import org.apache.fluss.annotation.Internal;

/**
 * The responsibility groups of the options in {@link ConfigOptions}.
 *
 * <p>Every option field in {@link ConfigOptions} sits under one section marker. The marker is a
 * field annotated with {@code @ConfigSection} that holds a group name from this class. The docs
 * generator ({@code fluss-docgen}) groups the option tables by these names. The order of the
 * markers in {@link ConfigGroups} is the order of the tables in the generated docs.
 *
 * <p>The groups follow the comment banners of the old single-file layout. Add a new constant here
 * when a new group is needed.
 */
@Internal
public final class ConfigGroups {

    public static final String CLUSTER = "Fluss Cluster";
    public static final String COORDINATOR_SERVER = "Coordinator Server";
    public static final String TABLET_SERVER = "Tablet Server";
    public static final String SERVER_TLS = "Server-side TLS";
    public static final String ZOOKEEPER = "ZooKeeper";
    public static final String ZOOKEEPER_CLIENT = "ZooKeeper Client";
    public static final String LOG = "Log";
    public static final String LOG_TIERED_STORAGE = "Log tiered storage";
    public static final String NETTY = "Netty";
    public static final String CLIENT = "Client";
    public static final String CLIENT_TLS = "Client-side TLS";
    public static final String TABLE = "Fluss Table";
    public static final String CONSUMER_OFFSETS = "Consumer Offsets";
    public static final String KV = "Kv";
    public static final String KV_ROCKSDB = "Kv RocksDB";
    public static final String KV_RECOVERING = "Kv recovering";
    public static final String KV_BACKPRESSURE = "Kv backpressure";
    public static final String METRICS = "Metrics";
    public static final String METRICS_PROMETHEUS_PUSH_GATEWAY = "Metrics Prometheus push gateway";
    public static final String METRICS_JMX = "Metrics JMX";
    public static final String METRICS_INFLUXDB = "Metrics InfluxDB";
    public static final String LAKEHOUSE = "Lakehouse storage";
    public static final String TIERING = "Tiering service";
    public static final String KAFKA = "Fluss Kafka";

    private ConfigGroups() {}

    /**
     * The value of a section marker field.
     *
     * <p>A marker field holds no option. The docs generator reads only the annotation, and {@link
     * ConfigOptions#getConfigOption(String)} skips a null value.
     *
     * @return always null
     */
    static ConfigOption<?> section() {
        return null;
    }
}
