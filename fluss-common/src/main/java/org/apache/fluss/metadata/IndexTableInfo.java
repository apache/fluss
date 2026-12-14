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

package org.apache.fluss.metadata;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.types.DataTypes;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Metadata for a physical secondary-index table. Its schema is derived in memory from the main
 * table, never persisted through SchemaJsonSerde, which forces primary keys to NOT NULL.
 */
@Internal
public final class IndexTableInfo extends TableInfo {
    public static final String PARTITION_ID_COLUMN_NAME = "__partition_id";
    public static final int INDEX_SCHEMA_ID = 1;
    public static final Duration DEFAULT_INDEX_LOG_TTL = Duration.ofMinutes(30);

    private final long mainTableId;
    private final String indexName;

    private IndexTableInfo(
            TableInfo mainTable,
            long tableId,
            Schema schema,
            List<String> bucketKeys,
            int bucketCount,
            Configuration properties,
            @Nullable String remoteDataDir,
            String indexName) {
        super(
                mainTable.getTablePath(),
                tableId,
                INDEX_SCHEMA_ID,
                schema,
                bucketKeys,
                Collections.emptyList(),
                bucketCount,
                properties,
                new Configuration(),
                remoteDataDir,
                null,
                mainTable.getCreatedTime(),
                mainTable.getModifiedTime());
        checkArgument(mainTable.getTableId() != UNKNOWN_TABLE_ID, "Index owner ID must be known.");
        checkArgument(indexName != null && !indexName.isEmpty(), "Index name must not be empty.");
        this.mainTableId = mainTable.getTableId();
        this.indexName = indexName;
    }

    /** Derives the registered index table's schema and storage configuration. */
    public static IndexTableInfo derive(
            TableInfo mainTableInfo,
            Schema.Index index,
            long indexTableId,
            int bucketCount,
            Map<String, String> registrationProperties,
            @Nullable String remoteDataDir) {
        if (mainTableInfo.isPartitioned()) {
            validatePartitionedIndex(mainTableInfo.getSchema(), index);
        }
        List<String> indexColumns = index.getColumnNames();
        List<String> keys = new ArrayList<>(indexColumns);
        Schema.Builder builder = Schema.newBuilder();
        for (String name : indexColumns) {
            builder.column(name, mainTableInfo.getSchema().getColumn(name).getDataType());
        }
        if (mainTableInfo.isPartitioned()) {
            keys.add(PARTITION_ID_COLUMN_NAME);
            builder.column(PARTITION_ID_COLUMN_NAME, DataTypes.BIGINT().copy(false));
        }
        for (String name : mainTableInfo.getPrimaryKeys()) {
            if (!indexColumns.contains(name)) {
                keys.add(name);
                builder.column(
                        name, mainTableInfo.getSchema().getColumn(name).getDataType().copy(false));
            }
        }
        Configuration registration = Configuration.fromMap(registrationProperties);
        Configuration properties = new Configuration();
        properties.set(
                ConfigOptions.TABLE_REPLICATION_FACTOR,
                registration
                        .getOptional(ConfigOptions.TABLE_REPLICATION_FACTOR)
                        .orElseGet(() -> mainTableInfo.getTableConfig().getReplicationFactor()));
        registration
                .getOptional(ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS)
                .ifPresent(
                        minIsr -> properties.set(ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS, minIsr));
        properties.set(ConfigOptions.TABLE_KV_FORMAT, KvFormat.COMPACTED);
        properties.set(ConfigOptions.TABLE_LOG_FORMAT, LogFormat.COMPACTED);
        mainTableInfo
                .getTableConfig()
                .getKvFormatVersion()
                .ifPresent(
                        version -> properties.set(ConfigOptions.TABLE_KV_FORMAT_VERSION, version));
        properties.set(ConfigOptions.TABLE_KV_KEY_LAYOUT, KvKeyLayout.NAMESPACED);
        properties.set(ConfigOptions.TABLE_KV_VALUE_ENCODING, KvValueEncoding.KEY_EXCLUDED);
        properties.set(ConfigOptions.TABLE_CHANGELOG_IMAGE, ChangelogImage.WAL);
        properties.set(ConfigOptions.TABLE_LOG_TTL, DEFAULT_INDEX_LOG_TTL);
        properties.set(ConfigOptions.TABLE_LOG_LOCAL_TTL, DEFAULT_INDEX_LOG_TTL);
        properties.set(
                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION,
                (mainTableInfo.isPartitioned() ? KvValueLayout.TAGGED : KvValueLayout.PLAIN)
                        .version());
        return new IndexTableInfo(
                mainTableInfo,
                indexTableId,
                builder.primaryKeyAllowingNullable(keys).build(),
                indexColumns,
                bucketCount,
                properties,
                remoteDataDir,
                index.getIndexName());
    }

    static void validatePartitionedIndex(Schema schema, Schema.Index index) {
        checkArgument(
                !schema.getPrimaryKeyColumnNames().contains(PARTITION_ID_COLUMN_NAME)
                        && !index.getColumnNames().contains(PARTITION_ID_COLUMN_NAME),
                "Column %s is reserved for partitioned index keys.",
                PARTITION_ID_COLUMN_NAME);
    }

    /** Returns the owning table ID. */
    public long getMainTableId() {
        return mainTableId;
    }

    /** Returns the declared index name. */
    public String getIndexName() {
        return indexName;
    }

    @Override
    public boolean equals(Object other) {
        if (!super.equals(other)) {
            return false;
        }
        IndexTableInfo that = (IndexTableInfo) other;
        return mainTableId == that.mainTableId && indexName.equals(that.indexName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), mainTableId, indexName);
    }

    @Override
    public String toString() {
        return "IndexTableInfo{mainTableId="
                + mainTableId
                + ", indexName="
                + indexName
                + ", tableInfo="
                + super.toString()
                + '}';
    }
}
