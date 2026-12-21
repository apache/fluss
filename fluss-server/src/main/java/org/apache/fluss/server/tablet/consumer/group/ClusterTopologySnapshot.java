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

package org.apache.fluss.server.tablet.consumer.group;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.metadata.ServerMetadataSnapshot;
import org.apache.fluss.server.metadata.TableTopologyMeta;

import javax.annotation.Nullable;

import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;

/** Active buckets for the subscribed tables from one published metadata snapshot. */
@Internal
public final class ClusterTopologySnapshot {
    private final Map<Long, Set<TableBucket>> bucketsByTable;

    ClusterTopologySnapshot(Map<Long, Set<TableBucket>> bucketsByTable) {
        this.bucketsByTable = bucketsByTable;
    }

    static ClusterTopologySnapshot from(ServerMetadataSnapshot snapshot, Set<Long> tableIds) {
        Map<Long, Set<TableBucket>> buckets = new TreeMap<>();
        boolean partitioned = false;
        for (long tableId : tableIds) {
            TableTopologyMeta meta = snapshot.getTableTopologyByTableId().get(tableId);
            if (meta == null) {
                continue;
            }
            buckets.put(tableId, new LinkedHashSet<>());
            if (meta.isPartitioned()) {
                partitioned = true;
            } else {
                addBuckets(buckets.get(tableId), tableId, null, meta.getNumBuckets());
            }
        }
        if (partitioned) {
            // A partition may predate a table resize. The routing cache can also contain a
            // partial list of leaders, so use the coordinator's per-partition counts.
            snapshot.getPartitionBucketCounts()
                    .forEach(
                            (partition, count) -> {
                                long tableId = partition.getTableId();
                                if (!buckets.containsKey(tableId)
                                        || !snapshot.getTableTopologyByTableId()
                                                .get(tableId)
                                                .isPartitioned()) {
                                    return;
                                }
                                long partitionId = partition.getPartitionId();
                                PhysicalTablePath path =
                                        snapshot.getPhysicalTablePath(partitionId).orElse(null);
                                if (path != null
                                        && !HISTORICAL_PARTITION_VALUE.equals(
                                                path.getPartitionName())) {
                                    addBuckets(buckets.get(tableId), tableId, partitionId, count);
                                }
                            });
        }
        return new ClusterTopologySnapshot(buckets);
    }

    /** Returns the available buckets by table ID. */
    public Map<Long, Set<TableBucket>> bucketsByTable() {
        return bucketsByTable;
    }

    private static void addBuckets(
            Set<TableBucket> buckets, long tableId, @Nullable Long partitionId, int count) {
        for (int bucket = 0; bucket < count; bucket++) {
            buckets.add(new TableBucket(tableId, partitionId, bucket));
        }
    }
}
