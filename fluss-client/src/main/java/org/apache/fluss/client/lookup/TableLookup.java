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

import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableInfo;

import javax.annotation.Nullable;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.fluss.utils.Preconditions.checkState;

/** API for configuring and creating {@link Lookuper}. */
public class TableLookup implements Lookup {

    private final TableInfo tableInfo;
    private final SchemaGetter schemaGetter;
    private final MetadataUpdater metadataUpdater;
    private final LookupClient lookupClient;
    @Nullable private final Supplier<SecondaryIndexLookup> indexLookup;

    @Nullable private final List<String> lookupColumnNames;

    private final boolean insertIfNotExists;
    private final boolean historicalPartitionFallbackEnabled;

    public TableLookup(
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            MetadataUpdater metadataUpdater,
            LookupClient lookupClient) {
        this(tableInfo, schemaGetter, metadataUpdater, lookupClient, null);
    }

    public TableLookup(
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            MetadataUpdater metadataUpdater,
            LookupClient lookupClient,
            @Nullable Supplier<SecondaryIndexLookup> indexLookup) {
        this(
                tableInfo,
                schemaGetter,
                metadataUpdater,
                lookupClient,
                indexLookup,
                null,
                false,
                true);
    }

    private TableLookup(
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            MetadataUpdater metadataUpdater,
            LookupClient lookupClient,
            @Nullable Supplier<SecondaryIndexLookup> indexLookup,
            @Nullable List<String> lookupColumnNames,
            boolean insertIfNotExists,
            boolean historicalPartitionFallbackEnabled) {
        this.tableInfo = tableInfo;
        this.schemaGetter = schemaGetter;
        this.metadataUpdater = metadataUpdater;
        this.lookupClient = lookupClient;
        this.indexLookup = indexLookup;
        this.lookupColumnNames = lookupColumnNames;
        this.insertIfNotExists = insertIfNotExists;
        this.historicalPartitionFallbackEnabled = historicalPartitionFallbackEnabled;
    }

    @Override
    public Lookup enableInsertIfNotExists() {
        return new TableLookup(
                tableInfo,
                schemaGetter,
                metadataUpdater,
                lookupClient,
                indexLookup,
                lookupColumnNames,
                true,
                historicalPartitionFallbackEnabled);
    }

    @Override
    public Lookup disableHistoricalPartitionFallback() {
        return new TableLookup(
                tableInfo,
                schemaGetter,
                metadataUpdater,
                lookupClient,
                indexLookup,
                lookupColumnNames,
                insertIfNotExists,
                false);
    }

    @Override
    public Lookup lookupBy(List<String> lookupColumnNames) {
        return new TableLookup(
                tableInfo,
                schemaGetter,
                metadataUpdater,
                lookupClient,
                indexLookup,
                lookupColumnNames,
                insertIfNotExists,
                historicalPartitionFallbackEnabled);
    }

    @Override
    public Lookuper createLookuper() {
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
            if (tableInfo.hasPrimaryKey() && lookupKeysArePrimaryKeys()) {
                throw new IllegalArgumentException(
                        "Can not perform prefix lookup on table '"
                                + tableInfo.getTablePath()
                                + "', because the lookup columns "
                                + lookupColumnNames
                                + " equals the physical primary keys "
                                + tableInfo.getPrimaryKeys()
                                + ". Please use primary key lookup (Lookuper without lookupBy) instead.");
            }
            List<String> prefixKeys =
                    PrefixKeyLookuper.tryResolvePrefixKeys(tableInfo, lookupColumnNames);
            Schema.Index index =
                    prefixKeys == null ? findMatchingSecondaryIndex(lookupColumnNames) : null;
            if (index != null) {
                if (insertIfNotExists) {
                    throw new IllegalArgumentException(
                            "insertIfNotExists cannot be enabled for secondary index lookup.");
                }
                checkState(
                        indexLookup != null,
                        "Secondary index lookup requires a connection. Use Table.newLookup().");
                SecondaryIndexLookup execution = indexLookup.get();
                IndexMetadata metadata =
                        metadataUpdater.resolveIndexMetadata(
                                tableInfo.getTablePath(),
                                tableInfo.getTableId(),
                                index.getIndexName());
                // Global secondary indexes cover active Fluss partitions only, not historical lake
                // partitions.
                Lookuper pointLookup =
                        new PrimaryKeyLookuper(
                                tableInfo,
                                schemaGetter,
                                metadataUpdater,
                                lookupClient,
                                false,
                                false);
                return new SecondaryIndexLookuper(
                        tableInfo,
                        index,
                        lookupColumnNames,
                        metadata,
                        pointLookup,
                        lookupClient,
                        execution);
            }
            if (prefixKeys == null) {
                prefixKeys =
                        PrefixKeyLookuper.validateAndGetPrefixKeys(tableInfo, lookupColumnNames);
            }
            if (insertIfNotExists) {
                throw new IllegalArgumentException(
                        "insertIfNotExists cannot be enabled for prefix key lookup, as currently we only support insertIfNotExists for primary key lookup.");
            }
            return new PrefixKeyLookuper(
                    tableInfo,
                    schemaGetter,
                    metadataUpdater,
                    lookupClient,
                    lookupColumnNames,
                    prefixKeys);
        }
    }

    @Nullable
    private Schema.Index findMatchingSecondaryIndex(List<String> columns) {
        Set<String> requested = new HashSet<>(columns);
        if (requested.size() != columns.size()) {
            return null;
        }
        Schema.Index asyncIndex = null;
        for (Schema.Index index : tableInfo.getSchema().getIndexes()) {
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
