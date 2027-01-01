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

package org.apache.fluss.client.lookup;

import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KvNamespace;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Full-primary-key lookup with an immutable physical route and no logical fallback. */
final class PhysicalBucketLookuper extends PrimaryKeyLookuper {
    private final TableBucket tableBucket;
    @Nullable private final String partitionName;
    private final int bucketCount;

    static PhysicalBucketLookuper create(
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            MetadataUpdater metadataUpdater,
            LookupClient lookupClient,
            TableBucket tableBucket) {
        metadataUpdater.refreshPhysicalTableMetadata(
                tableInfo.getTablePath(), tableBucket.getPartitionId());
        Cluster cluster = metadataUpdater.getCluster();
        if (!cluster.getTableId(tableInfo.getTablePath())
                .filter(id -> id == tableInfo.getTableId())
                .isPresent()) {
            throw new TableNotExistException(
                    "Physical table metadata does not match the captured table ID.");
        }
        String partitionName = null;
        if (tableBucket.getPartitionId() != null) {
            partitionName = cluster.getPartitionNameOrElseThrow(tableBucket.getPartitionId());
            checkArgument(
                    !HISTORICAL_PARTITION_VALUE.equals(partitionName),
                    "System partitions are not supported.");
            checkArgument(
                    cluster.getPartitionId(
                                    PhysicalTablePath.of(tableInfo.getTablePath(), partitionName))
                            .filter(id -> id.equals(tableBucket.getPartitionId()))
                            .isPresent(),
                    "The physical partition must belong to the captured table.");
        }
        int bucketCount = cluster.getBucketCountOrFallback(tableInfo, tableBucket.getPartitionId());
        checkArgument(
                tableBucket.getBucket() >= 0 && tableBucket.getBucket() < bucketCount,
                "Bucket ID must be in [0, %s).",
                bucketCount);
        return new PhysicalBucketLookuper(
                tableInfo,
                schemaGetter,
                metadataUpdater,
                lookupClient,
                tableBucket,
                partitionName,
                bucketCount);
    }

    private PhysicalBucketLookuper(
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            MetadataUpdater metadataUpdater,
            LookupClient lookupClient,
            TableBucket tableBucket,
            @Nullable String partitionName,
            int bucketCount) {
        super(tableInfo, schemaGetter, metadataUpdater, lookupClient, false, false);
        this.tableBucket = tableBucket;
        this.partitionName = partitionName;
        this.bucketCount = bucketCount;
    }

    @Override
    public CompletableFuture<LookupResult> lookup(InternalRow lookupKey) {
        checkNotNull(lookupKey, "lookupKey must not be null");
        if (partitionGetter != null) {
            checkArgument(
                    partitionGetter.getPartition(lookupKey).equals(partitionName),
                    "The lookup key must belong to the bound physical partition.");
        }
        byte[] primaryKey = primaryKeyEncoder.encodeKey(lookupKey);
        byte[] bucketKey =
                bucketKeyEncoder == primaryKeyEncoder
                        ? primaryKey
                        : bucketKeyEncoder.encodeKey(lookupKey);
        checkArgument(
                bucketingFunction.bucketing(bucketKey, bucketCount) == tableBucket.getBucket(),
                "The lookup key must belong to the bound physical bucket.");
        CompletableFuture<byte[]> rawFuture =
                lookupClient.lookup(
                        tableInfo.getTablePath(),
                        tableBucket,
                        keyLayout.encode(KvNamespace.DATA, primaryKey),
                        false,
                        null,
                        bucketCount);
        CompletableFuture<LookupResult> resultFuture =
                rawFuture.thenCompose(
                        value ->
                                decodeLookupResponse(
                                        value == null
                                                ? Collections.emptyList()
                                                : Collections.singletonList(value)));
        resultFuture.whenComplete(
                (result, error) -> {
                    if (resultFuture.isCancelled()) {
                        rawFuture.cancel(false);
                    }
                });
        return resultFuture;
    }
}
