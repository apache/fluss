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

package org.apache.fluss.server.zk.data;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Persisted identity and placement of a physical secondary-index table. */
public final class IndexRegistration {
    private final long mainTableId;
    private final long indexTableId;
    private final int bucketCount;
    private final Map<String, String> properties;
    private final @Nullable String remoteDataDir;

    /** Creates a registration for a physical index table. */
    public IndexRegistration(
            long mainTableId,
            long indexTableId,
            int bucketCount,
            Map<String, String> properties,
            @Nullable String remoteDataDir) {
        checkArgument(
                mainTableId >= 0 && indexTableId >= 0 && mainTableId != indexTableId,
                "Main and index table IDs must be distinct and non-negative.");
        checkArgument(bucketCount > 0, "Index bucket count must be positive.");
        this.mainTableId = mainTableId;
        this.indexTableId = indexTableId;
        this.bucketCount = bucketCount;
        this.properties = Collections.unmodifiableMap(new HashMap<>(properties));
        this.remoteDataDir = remoteDataDir;
    }

    /** Creates a registration using the index definition and main-table placement settings. */
    public static IndexRegistration newIndex(
            long mainTableId,
            long indexTableId,
            TableDescriptor mainTableDescriptor,
            Schema.Index index,
            String remoteDataDir) {
        return new IndexRegistration(
                mainTableId,
                indexTableId,
                resolveBucketCount(mainTableDescriptor, index),
                extractIndexRegistrationProperties(mainTableDescriptor),
                remoteDataDir);
    }

    /** Derives a physical index only for a registration owned by this main table generation. */
    public Optional<IndexTableInfo> toIndexTableInfo(TableInfo mainTable, String indexName) {
        if (mainTableId != mainTable.getTableId()) {
            return Optional.empty();
        }
        Schema.Index index =
                mainTable.getSchema().getIndexes().stream()
                        .filter(candidate -> candidate.getIndexName().equals(indexName))
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new FlussRuntimeException(
                                                "Registered index "
                                                        + indexName
                                                        + " is not declared in schema for "
                                                        + mainTable.getTablePath()));
        return Optional.of(
                IndexTableInfo.derive(
                        mainTable, index, indexTableId, bucketCount, properties, remoteDataDir));
    }

    public long getMainTableId() {
        return mainTableId;
    }

    public long getIndexTableId() {
        return indexTableId;
    }

    public int getBucketCount() {
        return bucketCount;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public @Nullable String getRemoteDataDir() {
        return remoteDataDir;
    }

    /** Returns a registration with the supplied remote data root. */
    public IndexRegistration newRemoteDataDir(String remoteDataDir) {
        return new IndexRegistration(
                mainTableId, indexTableId, bucketCount, properties, remoteDataDir);
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof IndexRegistration)) {
            return false;
        }
        IndexRegistration that = (IndexRegistration) other;
        return mainTableId == that.mainTableId
                && indexTableId == that.indexTableId
                && bucketCount == that.bucketCount
                && properties.equals(that.properties)
                && Objects.equals(remoteDataDir, that.remoteDataDir);
    }

    @Override
    public int hashCode() {
        return Objects.hash(mainTableId, indexTableId, bucketCount, properties, remoteDataDir);
    }

    @Override
    public String toString() {
        return "IndexRegistration{mainTableId="
                + mainTableId
                + ", indexTableId="
                + indexTableId
                + ", bucketCount="
                + bucketCount
                + ", properties="
                + properties
                + ", remoteDataDir="
                + remoteDataDir
                + '}';
    }

    private static Map<String, String> extractIndexRegistrationProperties(
            TableDescriptor mainTableDescriptor) {
        Map<String, String> properties = new HashMap<>();
        properties.put(
                ConfigOptions.TABLE_REPLICATION_FACTOR.key(),
                Integer.toString(mainTableDescriptor.getReplicationFactor()));
        String minIsr =
                mainTableDescriptor
                        .getProperties()
                        .get(ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS.key());
        if (minIsr != null) {
            properties.put(ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS.key(), minIsr);
        }
        return properties;
    }

    /** Returns the explicit index bucket count or the resolved main-table bucket count. */
    public static int resolveBucketCount(TableDescriptor mainTableDescriptor, Schema.Index index) {
        return index.getBucketCount() != null
                ? index.getBucketCount()
                : mainTableDescriptor
                        .getTableDistribution()
                        .flatMap(TableDescriptor.TableDistribution::getBucketCount)
                        .orElse(ConfigOptions.DEFAULT_BUCKET_NUMBER.defaultValue());
    }
}
