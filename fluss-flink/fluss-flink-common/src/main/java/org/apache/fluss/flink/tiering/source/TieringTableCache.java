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
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.tiering.TieringSplit;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.IOUtils;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.Map;

import static org.apache.fluss.client.tiering.TieringSplit.UNKNOWN_TIERING_ROUND_TIMESTAMP;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Keeps one table round per source reader. Flink may replace its idle split fetcher between
 * assignments, so the table must outlive individual split readers.
 */
final class TieringTableCache implements AutoCloseable {
    private final Connection connection;
    private final Map<Long, Integer> partitionBucketCounts = new HashMap<>();
    @Nullable private Table table;
    private long roundTimestamp = UNKNOWN_TIERING_ROUND_TIMESTAMP;

    TieringTableCache(Connection connection) {
        this.connection = connection;
    }

    Table getTable(TieringSplit split) {
        long tableId = split.getTableBucket().getTableId();
        TablePath path = split.getTablePath();
        long round = split.getTieringRoundTimestamp();
        if (table != null
                && round != UNKNOWN_TIERING_ROUND_TIMESTAMP
                && round == roundTimestamp
                && table.getTableInfo().getTableId() == tableId
                && table.getTableInfo().getTablePath().equals(path)) {
            return table;
        }

        roundTimestamp = UNKNOWN_TIERING_ROUND_TIMESTAMP;
        partitionBucketCounts.clear();
        if (table != null) {
            try {
                table.close();
                table = null;
            } catch (Exception e) {
                throw new FlussRuntimeException("Failed to close tiering table.", e);
            }
        }
        table = connection.getTable(path);
        TableInfo info = table.getTableInfo();
        checkArgument(
                info.getTableId() == tableId,
                "Table %s has id %s, but the tiering split expects %s.",
                path,
                info.getTableId(),
                tableId);
        if (info.isPartitioned()) {
            // Existing partitions can retain their original layout after ALTER bucket.num.
            try {
                for (PartitionInfo partition :
                        connection.getAdmin().listPartitionInfos(path, true).get()) {
                    partitionBucketCounts.put(
                            partition.getPartitionId(), partition.getBucketCount());
                }
            } catch (Exception e) {
                throw new FlussRuntimeException(
                        "Failed to list partition infos for table " + path, e);
            }
        }
        roundTimestamp = round;
        return table;
    }

    @Nullable
    Integer partitionBucketCount(@Nullable Long partitionId) {
        return partitionBucketCounts.get(partitionId);
    }

    @Override
    public void close() throws Exception {
        IOUtils.closeAll(table, connection);
    }
}
