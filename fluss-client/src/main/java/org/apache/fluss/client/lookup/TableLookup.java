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

package org.apache.fluss.client.lookup;

import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.table.ReadDirection;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableInfo;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** API for configuring and creating {@link Lookuper}. */
public class TableLookup implements Lookup {

    private final TableInfo tableInfo;
    private final SchemaGetter schemaGetter;
    private final MetadataUpdater metadataUpdater;
    private final LookupClient lookupClient;
    private final FlussConnection connection;

    @Nullable private final List<String> lookupColumnNames;
    @Nullable private final String rangeColumn;
    @Nullable private final ReadDirection direction;

    private final boolean insertIfNotExists;
    private final boolean historicalPartitionFallbackEnabled;

    public TableLookup(TableInfo tableInfo, SchemaGetter schemaGetter, FlussConnection connection) {
        this(
                tableInfo,
                schemaGetter,
                connection.getMetadataUpdater(),
                connection.getOrCreateLookupClient(),
                connection,
                null,
                false,
                true,
                null,
                null);
    }

    private TableLookup(
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            MetadataUpdater metadataUpdater,
            LookupClient lookupClient,
            FlussConnection connection,
            @Nullable List<String> lookupColumnNames,
            boolean insertIfNotExists,
            boolean historicalPartitionFallbackEnabled,
            @Nullable String rangeColumn,
            @Nullable ReadDirection direction) {
        this.tableInfo = tableInfo;
        this.schemaGetter = schemaGetter;
        this.metadataUpdater = metadataUpdater;
        this.lookupClient = lookupClient;
        this.connection = connection;
        this.historicalPartitionFallbackEnabled = historicalPartitionFallbackEnabled;
        this.lookupColumnNames =
                lookupColumnNames == null
                        ? null
                        : Collections.unmodifiableList(new ArrayList<>(lookupColumnNames));
        this.insertIfNotExists = insertIfNotExists;
        this.rangeColumn = rangeColumn;
        this.direction = direction;
    }

    @Override
    public Lookup direction(ReadDirection direction) {
        return new TableLookup(
                tableInfo,
                schemaGetter,
                metadataUpdater,
                lookupClient,
                connection,
                lookupColumnNames,
                insertIfNotExists,
                historicalPartitionFallbackEnabled,
                rangeColumn,
                checkNotNull(direction, "direction"));
    }

    @Override
    public Lookup enableInsertIfNotExists() {
        return new TableLookup(
                tableInfo,
                schemaGetter,
                metadataUpdater,
                lookupClient,
                connection,
                lookupColumnNames,
                true,
                historicalPartitionFallbackEnabled,
                rangeColumn,
                direction);
    }

    @Override
    public Lookup disableHistoricalPartitionFallback() {
        return new TableLookup(
                tableInfo,
                schemaGetter,
                metadataUpdater,
                lookupClient,
                connection,
                lookupColumnNames,
                insertIfNotExists,
                false,
                rangeColumn,
                direction);
    }

    @Override
    public Lookup lookupBy(List<String> lookupColumnNames) {
        return new TableLookup(
                tableInfo,
                schemaGetter,
                metadataUpdater,
                lookupClient,
                connection,
                lookupColumnNames,
                insertIfNotExists,
                historicalPartitionFallbackEnabled,
                rangeColumn,
                direction);
    }

    @Override
    public Lookup rangeBy(String columnName) {
        return new TableLookup(
                tableInfo,
                schemaGetter,
                metadataUpdater,
                lookupClient,
                connection,
                lookupColumnNames,
                insertIfNotExists,
                historicalPartitionFallbackEnabled,
                checkNotNull(columnName, "columnName"),
                direction);
    }

    @Override
    public Lookuper createLookuper() {
        checkArgument(
                direction == null || tableInfo.getTableConfig().isOrderedKeyEnabled(),
                "Read direction requires table.kv.ordered-key.enabled=true.");
        checkArgument(
                rangeColumn == null || lookupColumnNames != null,
                "Range lookup requires explicit lookupBy columns.");
        checkArgument(
                rangeColumn == null || !insertIfNotExists,
                "Range lookup cannot be combined with insert-if-not-exists.");
        if (lookupColumnNames == null) {
            if (insertIfNotExists) {
                // get all non-nullable columns that are not primary key columns and auto increment
                // columns, if there is any, throw exception, as we cannot fill values for those
                // columns when doing insert if not exists.
                List<String> notNullColumnNames =
                        tableInfo.getSchema().getColumns().stream()
                                .filter(column -> !column.getDataType().isNullable())
                                .map(Schema.Column::getName)
                                .filter(name -> !tableInfo.getPrimaryKeys().contains(name))
                                .filter(
                                        name ->
                                                !tableInfo
                                                        .getSchema()
                                                        .getAutoIncrementColumnNames()
                                                        .contains(name))
                                .collect(Collectors.toList());
                if (!notNullColumnNames.isEmpty()) {
                    throw new IllegalArgumentException(
                            "Lookup with insertIfNotExists enabled cannot be created for table '"
                                    + tableInfo.getTablePath()
                                    + "', because it contains non-nullable columns that are not primary key columns or auto increment columns: "
                                    + notNullColumnNames
                                    + ". ");
                }
            }
            return new PrimaryKeyLookuper(
                    tableInfo,
                    schemaGetter,
                    metadataUpdater,
                    lookupClient,
                    insertIfNotExists,
                    historicalPartitionFallbackEnabled);
        } else {
            // throw exception if the insertIfNotExists is enabled for prefix key lookup, as
            // currently we only support insertIfNotExists for primary key lookup.
            if (insertIfNotExists) {
                throw new IllegalArgumentException(
                        "insertIfNotExists cannot be enabled for prefix key lookup, as currently we only support insertIfNotExists for primary key lookup.");
            }
            if (lookupKeysArePrimaryKeys()) {
                throw new IllegalArgumentException(
                        "Can not perform prefix lookup on table '"
                                + tableInfo.getTablePath()
                                + "', because the lookup columns "
                                + lookupColumnNames
                                + " equals the physical primary keys "
                                + tableInfo.getPrimaryKeys()
                                + ". Please use primary key lookup (Lookuper without lookupBy) instead.");
            }
            Schema.Index index =
                    findMatchingSecondaryIndex(tableInfo.getSchema(), lookupColumnNames);
            if (index != null && !isPrimaryKeyPrefix()) {
                checkArgument(
                        rangeColumn == null && direction == null,
                        "Secondary index lookups do not support range bounds or read direction.");
                return SecondaryIndexLookuper.create(
                        tableInfo, schemaGetter, index, lookupColumnNames, connection);
            }
            return new PrefixKeyLookuper(
                    tableInfo,
                    schemaGetter,
                    metadataUpdater,
                    lookupClient,
                    lookupColumnNames,
                    rangeColumn,
                    direction);
        }
    }

    @Nullable
    static Schema.Index findMatchingSecondaryIndex(Schema schema, List<String> columns) {
        if (schema.getIndexes().isEmpty()) {
            return null;
        }
        Set<String> requested = new HashSet<>(columns);
        if (requested.size() != columns.size()) {
            return null;
        }
        Schema.Index asyncIndex = null;
        for (Schema.Index index : schema.getIndexes()) {
            if (index.getIndexType() == IndexType.SECONDARY
                    && index.getColumnNames().size() == requested.size()
                    && requested.containsAll(index.getColumnNames())) {
                if (index.getVisibility() == IndexVisibility.SYNC) {
                    return index;
                }
                if (asyncIndex == null) {
                    asyncIndex = index;
                }
            }
        }
        return asyncIndex;
    }

    // A valid main-table prefix takes precedence over a matching secondary index.
    private boolean isPrimaryKeyPrefix() {
        List<String> columns = lookupColumnNames;
        if (tableInfo.isPartitioned()) {
            if (!columns.containsAll(tableInfo.getPartitionKeys())) {
                return false;
            }
            columns = new ArrayList<>(columns);
            columns.removeAll(tableInfo.getPartitionKeys());
        }
        List<String> primaryKeys = tableInfo.getPhysicalPrimaryKeys();
        List<String> bucketKeys = tableInfo.getBucketKeys();
        return columns.size() >= bucketKeys.size()
                && columns.size() < primaryKeys.size()
                && columns.subList(0, bucketKeys.size()).equals(bucketKeys)
                && primaryKeys.subList(0, columns.size()).equals(columns);
    }

    private boolean lookupKeysArePrimaryKeys() {
        List<String> primaryKeys = tableInfo.getPrimaryKeys();
        return lookupColumnNames != null
                && lookupColumnNames.size() == primaryKeys.size()
                && new HashSet<>(lookupColumnNames).containsAll(primaryKeys);
    }

    @Override
    public <T> TypedLookuper<T> createTypedLookuper(Class<T> pojoClass) {
        return new TypedLookuperImpl<>(createLookuper(), tableInfo, lookupColumnNames, pojoClass);
    }
}
