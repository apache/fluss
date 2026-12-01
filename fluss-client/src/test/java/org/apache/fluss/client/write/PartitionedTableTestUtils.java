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

import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.cluster.BucketLocation;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.types.DataTypes;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;

/** Table metadata and cluster snapshots for partitioned writer tests. */
final class PartitionedTableTestUtils {
    private PartitionedTableTestUtils() {}

    static TableInfo createHistoricalTableInfo() {
        return createPartitionedTableInfo(AutoPartitionTimeUnit.DAY, 7, true);
    }

    static TableInfo createHistoricalTableInfo(AutoPartitionTimeUnit timeUnit, int numToRetain) {
        return createHistoricalTableInfo(timeUnit, numToRetain, true);
    }

    static TableInfo createHistoricalTableInfo(
            AutoPartitionTimeUnit timeUnit, int numToRetain, boolean primaryKey) {
        return createPartitionedTableInfo(timeUnit, numToRetain, true, primaryKey);
    }

    static TableInfo createPartitionedTableInfo(
            AutoPartitionTimeUnit timeUnit, int numToRetain, boolean historicalPartitionEnabled) {
        return createPartitionedTableInfo(timeUnit, numToRetain, historicalPartitionEnabled, true);
    }

    private static TableInfo createPartitionedTableInfo(
            AutoPartitionTimeUnit timeUnit,
            int numToRetain,
            boolean historicalPartitionEnabled,
            boolean primaryKey) {
        Schema.Builder schemaBuilder =
                Schema.newBuilder().column("id", DataTypes.INT()).column("dt", DataTypes.STRING());
        if (primaryKey) {
            schemaBuilder.primaryKey("id", "dt");
        }
        Schema schema = schemaBuilder.build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("dt")
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT, timeUnit)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION, numToRetain)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_TIMEZONE, "UTC")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.PAIMON)
                        .property(
                                ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED,
                                historicalPartitionEnabled)
                        .build();
        return TableInfo.of(
                DATA1_TABLE_PATH_PK,
                DATA1_TABLE_ID_PK,
                1,
                descriptor,
                DEFAULT_REMOTE_DATA_DIR,
                1L,
                1L);
    }

    static Cluster partitionedCluster(
            TableInfo tableInfo, Map<PhysicalTablePath, TableBucket> tableBucketsByPath) {
        Map<TableOrPartition, Integer> bucketCounts = new HashMap<>();
        for (TableBucket bucket : tableBucketsByPath.values()) {
            bucketCounts.put(
                    TableOrPartition.ofPartition(bucket.getPartitionId()),
                    tableInfo.getNumBuckets());
        }
        return partitionedCluster(tableInfo, tableBucketsByPath, bucketCounts);
    }

    static Cluster partitionedCluster(
            TableInfo tableInfo,
            Map<PhysicalTablePath, TableBucket> tableBucketsByPath,
            Map<TableOrPartition, Integer> bucketCountByTableOrPartition) {
        int[] replicas = new int[] {TestingMetadataUpdater.NODE1.id()};
        Map<PhysicalTablePath, List<BucketLocation>> bucketLocationsByPath = new HashMap<>();
        Map<PhysicalTablePath, Long> partitionIdsByPath = new HashMap<>();
        tableBucketsByPath.forEach(
                (physicalTablePath, tableBucket) -> {
                    bucketLocationsByPath.put(
                            physicalTablePath,
                            Collections.singletonList(
                                    new BucketLocation(
                                            physicalTablePath,
                                            tableBucket,
                                            TestingMetadataUpdater.NODE1.id(),
                                            replicas)));
                    partitionIdsByPath.put(physicalTablePath, tableBucket.getPartitionId());
                });
        return new Cluster(
                Collections.singletonMap(
                        TestingMetadataUpdater.NODE1.id(), TestingMetadataUpdater.NODE1),
                TestingMetadataUpdater.COORDINATOR,
                bucketLocationsByPath,
                Collections.singletonMap(tableInfo.getTablePath(), tableInfo.getTableId()),
                partitionIdsByPath,
                bucketCountByTableOrPartition,
                Collections.emptyMap());
    }
}
