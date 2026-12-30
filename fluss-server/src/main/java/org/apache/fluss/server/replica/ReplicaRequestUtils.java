/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.replica;

import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.LogOffsetOutOfRangeException;
import org.apache.fluss.exception.LookupLimitExceededException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.entity.UserContext;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.metrics.UserMetrics;
import org.apache.fluss.server.metrics.group.TableMetricGroup;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.apache.fluss.config.ConfigOptions.KV_FORMAT_VERSION_2;

/** Version-aware request handling for local replicas. */
final class ReplicaRequestUtils {
    private static final Logger LOG = LoggerFactory.getLogger(ReplicaManager.class);
    private static final short PRODUCE_LOG_VERSION_WITH_STORAGE_BACKPRESSURE = 2;
    private static final short FETCH_LOG_DEDUP_MIN_VERSION = 3;

    private ReplicaRequestUtils() {}

    static Map<TableBucket, ProduceLogResultForBucket> appendToLocalLog(
            ReplicaManager manager,
            UserMetrics userMetrics,
            Map<TableBucket, MemoryLogRecords> entriesPerBucket,
            int requiredAcks,
            @Nullable UserContext userContext,
            short apiVersion) {
        Map<TableBucket, ProduceLogResultForBucket> resultForBucketMap = new HashMap<>();
        for (Map.Entry<TableBucket, MemoryLogRecords> entry : entriesPerBucket.entrySet()) {
            TableBucket tb = entry.getKey();
            MemoryLogRecords records = entry.getValue();
            TableMetricGroup tableMetrics = null;
            try {
                Replica replica = manager.getReplicaOrException(tb);
                tableMetrics = replica.tableMetrics();
                tableMetrics.totalProduceLogRequests().inc();
                userMetrics.incBytesIn(userContext, replica.getTablePath(), records.sizeInBytes());
                LOG.trace("Append records to local log tablet for table bucket {}", tb);
                LogAppendInfo appendInfo = replica.appendRecordsToLeader(records, requiredAcks);
                long baseOffset = appendInfo.firstOffset();
                LOG.trace(
                        "Append to log {} beginning at offset {} and ending at offset {}",
                        tb,
                        baseOffset,
                        appendInfo.lastOffset());
                resultForBucketMap.put(
                        tb,
                        new ProduceLogResultForBucket(tb, baseOffset, appendInfo.lastOffset() + 1));
                tableMetrics.incLogBytesIn(appendInfo.validBytes());
                tableMetrics.incLogMessageIn(appendInfo.numMessages());
            } catch (StorageBackpressureException e) {
                resultForBucketMap.put(
                        tb,
                        new ProduceLogResultForBucket(
                                tb,
                                handleBackpressureError(
                                        tb,
                                        tableMetrics,
                                        e,
                                        apiVersion,
                                        PRODUCE_LOG_VERSION_WITH_STORAGE_BACKPRESSURE)));
            } catch (Exception e) {
                if (isUnexpectedException(e)) {
                    LOG.error("Error append records to local log on replica {}", tb, e);
                    if (tableMetrics != null) {
                        tableMetrics.failedProduceLogRequests().inc();
                    }
                }
                resultForBucketMap.put(
                        tb, new ProduceLogResultForBucket(tb, ApiError.fromThrowable(e)));
            }
        }
        return resultForBucketMap;
    }

    static boolean isUnexpectedException(Exception e) {
        return !(e instanceof UnknownTableOrBucketException
                || e instanceof NotLeaderOrFollowerException
                || e instanceof LogOffsetOutOfRangeException
                || e instanceof LookupLimitExceededException
                || e instanceof StorageBackpressureException);
    }

    static ApiError handleBackpressureError(
            TableBucket tableBucket,
            @Nullable TableMetricGroup tableMetrics,
            StorageBackpressureException exception,
            short apiVersion,
            short minVersion) {
        if (tableMetrics != null) {
            tableMetrics.incKvBackpressureRejectedRequests();
        }
        LOG.debug("Write rejected by KV backpressure for table bucket {}", tableBucket);
        return apiVersion < minVersion
                ? new ApiError(Errors.KV_STORAGE_EXCEPTION, exception.getMessage())
                : ApiError.fromThrowable(exception);
    }

    static void validateFetchVersion(Replica replica, boolean isFromFollower, short apiVersion) {
        if (!isFromFollower
                && replica.getTableInfo().hasDedupKeys()
                && apiVersion < FETCH_LOG_DEDUP_MIN_VERSION) {
            throw new UnsupportedVersionException(
                    String.format(
                            "Reading deduplicating log table %s requires FETCH_LOG version %d or higher, but got version %d.",
                            replica.getTablePath(), FETCH_LOG_DEDUP_MIN_VERSION, apiVersion));
        }
    }

    static void validateClientVersionForPkTable(int apiVersion, TableInfo tableInfo) {
        if (apiVersion >= 1) {
            return;
        }
        TableConfig tableConfig = tableInfo.getTableConfig();
        Optional<Integer> kvFormatVersion = tableConfig.getKvFormatVersion();
        if (tableConfig.getDataLakeFormat().isPresent()
                && kvFormatVersion.isPresent()
                && kvFormatVersion.get() == KV_FORMAT_VERSION_2
                && !tableInfo.isDefaultBucketKey()) {
            throw new UnsupportedVersionException(
                    String.format(
                            "Client API version %d is not supported for table '%s'. "
                                    + "This table uses new key encoding strategy (kv format version %d). "
                                    + "Please upgrade your Fluss client to a newer version.",
                            apiVersion, tableInfo.getTablePath(), kvFormatVersion.get()));
        }
    }
}
