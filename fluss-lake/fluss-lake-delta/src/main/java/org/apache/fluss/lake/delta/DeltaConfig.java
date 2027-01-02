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

package org.apache.fluss.lake.delta;

import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TablePath;

import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;

import java.io.File;
import java.util.Map;

/**
 * Options of the Delta Lake storage.
 *
 * <p>The options come from the {@code datalake.delta.*} cluster options with the prefix removed.
 * {@code warehouse} is required. All options are also passed to the Hadoop configuration of the
 * Delta Kernel engine, so file system options such as {@code fs.s3a.endpoint} can be set the same
 * way. The {@code core-site.xml} and {@code hdfs-site.xml} files in {@code HADOOP_HOME} and {@code
 * HADOOP_CONF_DIR} are loaded too. {@code HADOOP_CONF_DIR} overrides {@code HADOOP_HOME}, and the
 * options override both.
 *
 * <p>On S3, Delta Kernel commits through {@code S3SingleDriverLogStore} by default, which keeps
 * writers of a table mutually exclusive only within one JVM. The coordinator ({@code ALTER TABLE}),
 * the tiering job and other engines run in different JVMs, so a commit of the same version can
 * silently replace another one. Set {@code io.delta.kernel.logStore.<scheme>.impl} to a log store
 * that is safe across JVMs, such as {@code io.delta.storage.S3DynamoDBLogStore}, for every writer
 * of the table. Setting only the option fails: {@code S3DynamoDBLogStore} isn't in the plugin jar,
 * it comes with {@code delta-storage-s3-dynamodb} and needs the AWS SDK v1.
 */
public class DeltaConfig {

    /** The root path that holds one directory per Delta table: {@code warehouse/db/table}. */
    public static final String WAREHOUSE = "warehouse";

    /**
     * The number of rows a lake writer buffers before it writes them out as Parquet files. Each
     * flush writes at least one file, so a larger value gives fewer and bigger files at the cost of
     * memory.
     */
    public static final String WRITE_BATCH_SIZE = "write.batch-size";

    /** The engine name recorded in the {@code commitInfo} of every Delta commit. */
    public static final String ENGINE_INFO = "Apache-Fluss";

    /** The Delta domain that keeps the snapshot properties of the latest Fluss tiering commit. */
    public static final String FLUSS_DOMAIN = "fluss.tiering";

    /**
     * The number of times Kernel retries a failed commit. Kernel's default of 200 would block the
     * caller for a long time when the storage keeps failing.
     */
    public static final int MAX_COMMIT_RETRIES = 3;

    static final int DEFAULT_WRITE_BATCH_SIZE = 100_000;

    private DeltaConfig() {}

    /** Returns the path of the Delta table for the given Fluss table. */
    public static String tablePath(Configuration options, TablePath tablePath) {
        String warehouse = options.toMap().get(WAREHOUSE);
        if (warehouse == null) {
            throw new IllegalArgumentException("Missing required option " + WAREHOUSE);
        }
        while (warehouse.endsWith("/")) {
            warehouse = warehouse.substring(0, warehouse.length() - 1);
        }
        return warehouse + "/" + tablePath.getDatabaseName() + "/" + tablePath.getTableName();
    }

    /** Returns the write batch size, a table custom property wins over the cluster option. */
    public static int writeBatchSize(Configuration options, Map<String, String> tableProperties) {
        String value = tableProperties.get(WRITE_BATCH_SIZE);
        if (value == null) {
            value = options.toMap().get(WRITE_BATCH_SIZE);
        }
        int batchSize = value == null ? DEFAULT_WRITE_BATCH_SIZE : Integer.parseInt(value);
        if (batchSize <= 0) {
            throw new IllegalArgumentException(
                    WRITE_BATCH_SIZE + " must be positive, but is " + batchSize);
        }
        return batchSize;
    }

    /** Creates a Delta Kernel engine backed by Hadoop file systems. */
    public static Engine createEngine(Configuration options) {
        return DefaultEngine.create(hadoopConf(options));
    }

    static org.apache.hadoop.conf.Configuration hadoopConf(Configuration options) {
        org.apache.hadoop.conf.Configuration hadoopConf =
                new org.apache.hadoop.conf.Configuration();
        String hadoopHome = System.getenv("HADOOP_HOME");
        if (hadoopHome != null) {
            addHadoopConfDir(hadoopConf, hadoopHome + "/conf");
            addHadoopConfDir(hadoopConf, hadoopHome + "/etc/hadoop");
        }
        String hadoopConfDir = System.getenv("HADOOP_CONF_DIR");
        if (hadoopConfDir != null) {
            addHadoopConfDir(hadoopConf, hadoopConfDir);
        }
        for (Map.Entry<String, String> entry : options.toMap().entrySet()) {
            hadoopConf.set(entry.getKey(), entry.getValue());
        }
        return hadoopConf;
    }

    private static void addHadoopConfDir(
            org.apache.hadoop.conf.Configuration hadoopConf, String dir) {
        for (String name : new String[] {"core-site.xml", "hdfs-site.xml"}) {
            File file = new File(dir, name);
            if (file.isFile()) {
                hadoopConf.addResource(new org.apache.hadoop.fs.Path(file.toURI()));
            }
        }
    }
}
