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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.lake.delta.utils.DeltaPartitionLiterals;
import org.apache.fluss.lake.delta.utils.DeltaSchemas;
import org.apache.fluss.lake.delta.utils.FlussDataTypeToDeltaDataType;
import org.apache.fluss.lake.lakestorage.LakeCatalog;
import org.apache.fluss.metadata.LakeTableUtil;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.RowType;

import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.ConcurrentWriteException;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.TableAlreadyExistsException;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * A Delta Lake implementation of {@link LakeCatalog}.
 *
 * <p>Every Fluss table maps to a path-based Delta table at {@code warehouse/db/table}, which can be
 * registered as an external table in a metastore such as Unity Catalog.
 */
public class DeltaLakeCatalog implements LakeCatalog {

    private static final String DOMAIN_METADATA_FEATURE = "domainMetadata";

    private static final String FEATURE_PROPERTY_PREFIX = "delta.feature.";

    /** The only value of a {@code delta.feature.*} property that Kernel accepts. */
    private static final String FEATURE_SUPPORTED = "supported";

    /**
     * Table properties of every created Delta table. Domain metadata keeps the Fluss offsets of
     * each tiering commit, see {@link DeltaConfig#FLUSS_DOMAIN}.
     */
    static final Map<String, String> DEFAULT_TABLE_PROPERTIES =
            Collections.singletonMap(
                    FEATURE_PROPERTY_PREFIX + DOMAIN_METADATA_FEATURE, FEATURE_SUPPORTED);

    private static final String DELTA_PROPERTY_PREFIX = "delta.";

    /**
     * Prefix of the Fluss table properties mirrored to the Delta table, same as for Paimon and
     * Iceberg. Tiering never reads them back, they only show how the table is configured in Fluss.
     */
    static final String FLUSS_PROPERTY_PREFIX = "fluss.";

    /**
     * Tiering can't compact a Delta table yet. Rejecting the option keeps users from assuming that
     * small files are taken care of; other engines can compact the table instead.
     */
    private static final String AUTO_COMPACTION_UNSUPPORTED =
            String.format(
                    "Tiering to Delta Lake doesn't support '%s' yet. Compact the Delta table with "
                            + "another engine instead.",
                    ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION.key());

    private final Configuration options;

    public DeltaLakeCatalog(Configuration options) {
        this.options = options;
    }

    @Override
    public void createTable(TablePath tablePath, TableDescriptor tableDescriptor, Context context)
            throws TableAlreadyExistException {
        if (tableDescriptor.hasPrimaryKey()) {
            throw new InvalidTableException(
                    "Currently, we don't support tiering a primary key table to Delta Lake.");
        }
        if (Configuration.fromMap(tableDescriptor.getProperties())
                .get(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION)) {
            throw new InvalidTableException(AUTO_COMPACTION_UNSUPPORTED);
        }
        try {
            DeltaConfig.writeBatchSize(options, tableDescriptor.getCustomProperties());
        } catch (IllegalArgumentException e) {
            throw new InvalidTableException(
                    String.format(
                            "Invalid value for %s: %s",
                            DeltaConfig.WRITE_BATCH_SIZE, e.getMessage()));
        }
        RowType rowType = tableDescriptor.getSchema().getRowType();
        List<String> partitionKeys = tableDescriptor.getPartitionKeys();
        // Data files don't contain the partition columns, and Kernel can't write a Parquet file
        // without columns.
        if (partitionKeys.containsAll(rowType.getFieldNames())) {
            throw new InvalidTableException(
                    String.format(
                            "Tiering to Delta Lake needs a column that isn't a partition key, but "
                                    + "all columns of table %s are partition keys.",
                            tablePath));
        }
        for (String partitionKey : partitionKeys) {
            DataTypeRoot root =
                    rowType.getTypeAt(rowType.getFieldIndex(partitionKey)).getTypeRoot();
            if (!DeltaPartitionLiterals.isSupported(root)) {
                throw new InvalidTableException(
                        String.format(
                                "Delta Lake doesn't support partition key '%s' of type %s.",
                                partitionKey, root));
            }
        }
        StructType schema;
        try {
            schema = FlussDataTypeToDeltaDataType.toDeltaSchema(rowType);
        } catch (UnsupportedOperationException e) {
            throw new InvalidTableException(e.getMessage());
        }

        Engine engine = DeltaConfig.createEngine(options);
        try {
            Transaction transaction =
                    buildCreateTransaction(tablePath, tableDescriptor, schema, engine);
            if (context.getCurrentLakeSnapshotId().isPresent()) {
                throw new InvalidAlterTableException(
                        String.format(
                                "Fluss has already tiered table %s to Delta Lake, but the Delta "
                                        + "table doesn't exist anymore.",
                                tablePath));
            }
            transaction.commit(engine, CloseableIterable.emptyIterable());
        } catch (TableAlreadyExistsException | ConcurrentWriteException e) {
            // The Delta table is left by an earlier attempt to create the same Fluss table, or a
            // concurrent CREATE TABLE IF NOT EXISTS has just created it.
            validateExistingTable(tablePath, tableDescriptor, schema, engine, context);
        }
    }

    /**
     * Mirrors Fluss-side option changes such as {@code table.datalake.freshness} to the {@code
     * fluss.*} properties of the Delta table in one metadata-only commit. Changes of {@code
     * delta.*} properties and of the schema are rejected, they would otherwise be recorded by Fluss
     * but never reach the Delta table.
     */
    @Override
    public void alterTable(TablePath tablePath, List<TableChange> tableChanges, Context context)
            throws TableNotExistException {
        for (TableChange change : tableChanges) {
            if (change instanceof TableChange.ModifyBucketCount) {
                throw new UnsupportedOperationException(
                        "Bucket count rescale is not supported by the Delta Lake catalog yet.");
            }
            if (!(change instanceof TableChange.SetOption
                    || change instanceof TableChange.ResetOption)) {
                throw new InvalidAlterTableException(
                        "Altering the schema of a Delta Lake table is not supported yet: "
                                + change);
            }
            if (LakeTableUtil.isLakeTablePathChange(change)) {
                throw new InvalidAlterTableException(
                        "The Delta table path can't be altered: " + change);
            }
            if (enablesAutoCompaction(change)) {
                throw new InvalidAlterTableException(AUTO_COMPACTION_UNSUPPORTED);
            }
            if (change instanceof TableChange.SetOption) {
                TableChange.SetOption option = (TableChange.SetOption) change;
                if (option.getKey().equals(DeltaConfig.WRITE_BATCH_SIZE)) {
                    try {
                        DeltaConfig.writeBatchSize(
                                options,
                                Collections.singletonMap(option.getKey(), option.getValue()));
                    } catch (IllegalArgumentException e) {
                        throw new InvalidAlterTableException(
                                String.format(
                                        "Invalid value for %s: %s",
                                        DeltaConfig.WRITE_BATCH_SIZE, e.getMessage()));
                    }
                }
            }
        }

        String path = DeltaConfig.tablePath(options, tablePath);
        Engine engine = DeltaConfig.createEngine(options);
        Snapshot snapshot;
        try {
            snapshot = TableManager.loadSnapshot(path).build(engine);
        } catch (TableNotFoundException e) {
            throw new TableNotExistException("Delta table " + path + " does not exist.", e);
        }
        for (TableChange change : tableChanges) {
            checkDeltaPropertyUnchanged(change, snapshot);
        }

        // Fold the changes in order so that the last change of a key wins and a key never ends
        // up both added and removed in the same commit.
        Map<String, String> added = new HashMap<>();
        Set<String> removed = new HashSet<>();
        for (TableChange change : tableChanges) {
            if (change instanceof TableChange.SetOption) {
                TableChange.SetOption option = (TableChange.SetOption) change;
                if (!option.getKey().startsWith(DELTA_PROPERTY_PREFIX)) {
                    String key = FLUSS_PROPERTY_PREFIX + option.getKey();
                    removed.remove(key);
                    added.put(key, option.getValue());
                }
            } else {
                TableChange.ResetOption option = (TableChange.ResetOption) change;
                if (!option.getKey().startsWith(DELTA_PROPERTY_PREFIX)) {
                    String key = FLUSS_PROPERTY_PREFIX + option.getKey();
                    added.remove(key);
                    removed.add(key);
                }
            }
        }
        if (added.isEmpty() && removed.isEmpty()) {
            return;
        }
        snapshot.buildUpdateTableTransaction(DeltaConfig.ENGINE_INFO, Operation.MANUAL_UPDATE)
                .withTablePropertiesAdded(added)
                .withTablePropertiesRemoved(removed)
                .withMaxRetries(DeltaConfig.MAX_COMMIT_RETRIES)
                .build(engine)
                .commit(engine, CloseableIterable.emptyIterable());
    }

    /**
     * Builds the transaction that creates the Delta table. Kernel checks the table and its
     * properties here, so its errors are reported as an invalid table. Errors of the commit are
     * not, they can also come from the storage.
     */
    private Transaction buildCreateTransaction(
            TablePath tablePath,
            TableDescriptor tableDescriptor,
            StructType schema,
            Engine engine) {
        String path = DeltaConfig.tablePath(options, tablePath);
        List<String> partitionKeys = tableDescriptor.getPartitionKeys();
        DataLayoutSpec layout =
                partitionKeys.isEmpty()
                        ? DataLayoutSpec.noDataLayout()
                        : DataLayoutSpec.partitioned(
                                partitionKeys.stream()
                                        .map(Column::new)
                                        .collect(Collectors.toList()));
        Transaction transaction;
        try {
            transaction =
                    TableManager.buildCreateTableTransaction(path, schema, DeltaConfig.ENGINE_INFO)
                            .withDataLayoutSpec(layout)
                            .withTableProperties(tableProperties(tableDescriptor))
                            .withMaxRetries(DeltaConfig.MAX_COMMIT_RETRIES)
                            .build(engine);
        } catch (TableAlreadyExistsException e) {
            // also a KernelException, but handled by createTable
            throw e;
        } catch (KernelException | IllegalArgumentException e) {
            // e.g. a valid Delta property Kernel doesn't know, such as delta.targetFileSize, or a
            // value it can't parse, such as delta.checkpointInterval=abc
            throw new InvalidTableException(
                    String.format(
                            "Delta Kernel can't create the Delta table for %s: %s",
                            tablePath, e.getMessage()),
                    e);
        }
        // Column mapping, also enabled implicitly by e.g. delta.enableIcebergCompatV2, annotates
        // the schema. Delta Kernel can't write to such a table, so tiering would always fail.
        if (!transaction.getSchema(engine).equals(schema)) {
            throw new InvalidTableException(
                    String.format(
                            "The delta.* properties of table %s enable column mapping, which "
                                    + "tiering to Delta Lake doesn't support.",
                            tablePath));
        }
        return transaction;
    }

    /**
     * Checks that the Fluss table can use the existing Delta table: the schema, the partition
     * columns and the {@code delta.*} properties match, and all data is from this Fluss table.
     */
    private void validateExistingTable(
            TablePath tablePath,
            TableDescriptor tableDescriptor,
            StructType schema,
            Engine engine,
            Context context) {
        String path = DeltaConfig.tablePath(options, tablePath);
        Snapshot existing = TableManager.loadSnapshot(path).build(engine);
        try {
            // only checks that Kernel can write to the table, nothing is committed
            existing.buildUpdateTableTransaction(DeltaConfig.ENGINE_INFO, Operation.MANUAL_UPDATE)
                    .build(engine);
        } catch (KernelException e) {
            throw new TableAlreadyExistException(
                    String.format(
                            "Delta table %s already exists, but Delta Kernel can't write to it: %s",
                            path, e.getMessage()),
                    e);
        }
        if (!DeltaSchemas.withoutComments(existing.getSchema()).equals(schema)
                || !existing.getPartitionColumnNames().equals(tableDescriptor.getPartitionKeys())) {
            throw new TableAlreadyExistException(
                    String.format(
                            "Delta table %s already exists with schema %s and partition "
                                    + "columns %s, which don't match the Fluss table %s.",
                            path,
                            existing.getSchema(),
                            existing.getPartitionColumnNames(),
                            tablePath));
        }
        // delta.* properties can't be altered later, so they must match already
        for (Map.Entry<String, String> property : tableProperties(tableDescriptor).entrySet()) {
            String key = property.getKey();
            if (!key.startsWith(DELTA_PROPERTY_PREFIX)) {
                continue;
            }
            String existingValue = getDeltaProperty(existing, key);
            if (!property.getValue().equals(existingValue)) {
                throw new TableAlreadyExistException(
                        String.format(
                                "Delta table %s already exists %s, but the Fluss table %s needs "
                                        + "%s=%s.",
                                path,
                                existingValue == null
                                        ? "without " + key
                                        : "with " + key + "=" + existingValue,
                                tablePath,
                                key,
                                property.getValue()));
            }
        }
        // Without a registered snapshot, data in the Delta table isn't from this Fluss table, e.g.
        // rows tiered by a dropped table of the same name.
        if ((context.isCreatingFlussTable() || !context.getCurrentLakeSnapshotId().isPresent())
                && !isEmpty(existing, engine)) {
            throw new TableAlreadyExistException(
                    String.format(
                            "Delta table %s already exists and is not empty. Drop the Delta table "
                                    + "or use another name for the Fluss table %s.",
                            path, tablePath));
        }
        // a recreated Delta table starts again at version 0 and has no Fluss tiering commit
        Optional<Long> registered = context.getCurrentLakeSnapshotId();
        if (registered.isPresent()
                && (registered.get() > existing.getVersion()
                        || !existing.getDomainMetadata(DeltaConfig.FLUSS_DOMAIN).isPresent())) {
            throw new TableAlreadyExistException(
                    String.format(
                            "Delta table %s was recreated after Fluss registered version %s.",
                            path, registered.get()));
        }
    }

    private static boolean enablesAutoCompaction(TableChange change) {
        if (!(change instanceof TableChange.SetOption)) {
            return false;
        }
        TableChange.SetOption option = (TableChange.SetOption) change;
        return option.getKey().equals(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION.key())
                && Configuration.fromMap(
                                Collections.singletonMap(option.getKey(), option.getValue()))
                        .get(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION);
    }

    /**
     * Rejects a change of a {@code delta.*} property, which would otherwise be recorded by Fluss
     * but never reach the Delta table. A change that matches the Delta table is accepted, because
     * enabling datalake replays the properties that {@link #createTable} has just applied.
     */
    private static void checkDeltaPropertyUnchanged(TableChange change, Snapshot snapshot) {
        String key;
        String value;
        if (change instanceof TableChange.SetOption) {
            key = ((TableChange.SetOption) change).getKey();
            value = ((TableChange.SetOption) change).getValue();
        } else {
            key = ((TableChange.ResetOption) change).getKey();
            value = null;
        }
        if (key.startsWith(DELTA_PROPERTY_PREFIX)
                && !Objects.equals(value, getDeltaProperty(snapshot, key))) {
            throw new InvalidAlterTableException(
                    String.format(
                            "Altering the Delta table property '%s' is not supported yet.", key));
        }
    }

    /**
     * Returns the value of a {@code delta.*} property of the Delta table, or null if the table
     * doesn't have it. Kernel moves {@code delta.feature.*} properties into the protocol, and
     * ignores the case of the feature names and of the other keys.
     */
    @Nullable
    private static String getDeltaProperty(Snapshot snapshot, String key) {
        if (key.startsWith(FEATURE_PROPERTY_PREFIX)) {
            String feature = key.substring(FEATURE_PROPERTY_PREFIX.length());
            return snapshot.getProtocol().getWriterFeatures().stream()
                            .anyMatch(feature::equalsIgnoreCase)
                    ? FEATURE_SUPPORTED
                    : null;
        }
        Map<String, String> properties = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        properties.putAll(snapshot.getTableProperties());
        return properties.get(key);
    }

    /**
     * Returns whether the Delta table holds no data of a Fluss table: no data files and no {@code
     * fluss.tiering} domain metadata. A table left by an earlier attempt to create the same Fluss
     * table is empty.
     */
    private static boolean isEmpty(Snapshot snapshot, Engine engine) {
        if (snapshot.getDomainMetadata(DeltaConfig.FLUSS_DOMAIN).isPresent()) {
            return false;
        }
        try (CloseableIterator<FilteredColumnarBatch> scanFiles =
                snapshot.getScanBuilder().build().getScanFiles(engine)) {
            while (scanFiles.hasNext()) {
                // getRows() applies the selection vector, so files removed later aren't counted
                try (CloseableIterator<Row> rows = scanFiles.next().getRows()) {
                    if (rows.hasNext()) {
                        return false;
                    }
                }
            }
            return true;
        } catch (IOException e) {
            throw new UncheckedIOException(
                    String.format(
                            "Failed to list the data files of Delta table %s.", snapshot.getPath()),
                    e);
        }
    }

    /**
     * Passes the {@code delta.*} custom properties of the Fluss table to the Delta table as they
     * are and mirrors every other Fluss property with the {@code fluss.} prefix.
     */
    private static Map<String, String> tableProperties(TableDescriptor tableDescriptor) {
        Map<String, String> properties = new HashMap<>(DEFAULT_TABLE_PROPERTIES);
        tableDescriptor.getProperties().forEach((k, v) -> putFlussProperty(k, v, properties));
        tableDescriptor.getCustomProperties().forEach((k, v) -> putFlussProperty(k, v, properties));
        return properties;
    }

    private static void putFlussProperty(String key, String value, Map<String, String> properties) {
        if (key.startsWith(DELTA_PROPERTY_PREFIX)) {
            properties.put(key, value);
        } else {
            properties.put(FLUSS_PROPERTY_PREFIX + key, value);
        }
    }
}
