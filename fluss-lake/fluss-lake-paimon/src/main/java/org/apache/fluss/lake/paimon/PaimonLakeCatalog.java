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

package org.apache.fluss.lake.paimon;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.lake.lakestorage.LakeCatalog;
import org.apache.fluss.metadata.LakeTableUtil;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.IOUtils;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.BranchManager;
import org.apache.paimon.utils.SnapshotManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.fluss.lake.paimon.utils.PaimonConversions.toFlussTableDescriptor;
import static org.apache.fluss.lake.paimon.utils.PaimonConversions.toPaimon;
import static org.apache.fluss.lake.paimon.utils.PaimonConversions.toPaimonSchema;
import static org.apache.fluss.lake.paimon.utils.PaimonConversions.toPaimonSchemaChanges;
import static org.apache.fluss.lake.paimon.utils.PaimonConversions.validateAddedColumnAggregation;
import static org.apache.fluss.lake.paimon.utils.PaimonTableValidation.checkTableIsEmpty;
import static org.apache.fluss.lake.paimon.utils.PaimonTableValidation.isPaimonSchemaCompatible;
import static org.apache.fluss.metadata.TableDescriptor.BUCKET_COLUMN_NAME;
import static org.apache.fluss.metadata.TableDescriptor.OFFSET_COLUMN_NAME;
import static org.apache.fluss.metadata.TableDescriptor.TIMESTAMP_COLUMN_NAME;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A Paimon implementation of {@link LakeCatalog}. */
public class PaimonLakeCatalog implements LakeCatalog {

    private static final Logger LOG = LoggerFactory.getLogger(PaimonLakeCatalog.class);
    private static final String PAIMON_PATH_KEY = "paimon.path";

    private static final String BUCKET_NUM_PROPERTY = "bucket.num";

    public static final LinkedHashMap<String, DataType> LEGACY_SYSTEM_COLUMNS =
            new LinkedHashMap<>();

    static {
        // We need __bucket system column to filter out the given bucket
        // for paimon bucket-unaware append only table.
        // It's not required for paimon bucket-aware table like primary key table
        // and bucket-aware append only table, but legacy tables always carry the system column
        // for consistent behavior. Under FIP-27 these columns are no longer added to newly created
        // (clean) tables; they only remain on legacy tables created before FIP-27.
        LEGACY_SYSTEM_COLUMNS.put(BUCKET_COLUMN_NAME, DataTypes.INT());
        LEGACY_SYSTEM_COLUMNS.put(OFFSET_COLUMN_NAME, DataTypes.BIGINT());
        LEGACY_SYSTEM_COLUMNS.put(TIMESTAMP_COLUMN_NAME, DataTypes.TIMESTAMP_LTZ_MILLIS());
    }

    private final Catalog paimonCatalog;

    public PaimonLakeCatalog(Configuration configuration) {
        this.paimonCatalog =
                CatalogFactory.createCatalog(
                        CatalogContext.create(Options.fromMap(configuration.toMap())));
    }

    @VisibleForTesting
    protected Catalog getPaimonCatalog() {
        return paimonCatalog;
    }

    @Override
    public TableDescriptor getTableDescriptor(TablePath tablePath) throws TableNotExistException {
        try {
            Table table = paimonCatalog.getTable(toPaimon(tablePath));
            if (!(table instanceof FileStoreTable)) {
                throw new InvalidTableException(
                        String.format("Paimon table %s is not a file store table.", tablePath));
            }
            return toFlussTableDescriptor(tablePath, (FileStoreTable) table);
        } catch (Catalog.TableNotExistException e) {
            throw new TableNotExistException("Table " + tablePath + " does not exist in Paimon.");
        }
    }

    @Override
    public Optional<Long> getLatestSnapshotId(TablePath tablePath) throws TableNotExistException {
        try {
            Table table = paimonCatalog.getTable(toPaimon(tablePath));
            if (!(table instanceof FileStoreTable)) {
                throw new InvalidTableException(
                        String.format("Paimon table %s is not a file store table.", tablePath));
            }
            return Optional.ofNullable(
                    ((FileStoreTable) table).snapshotManager().latestSnapshotId());
        } catch (Catalog.TableNotExistException e) {
            throw new TableNotExistException("Table " + tablePath + " does not exist in Paimon.");
        }
    }

    @Override
    public void createTable(TablePath tablePath, TableDescriptor tableDescriptor, Context context)
            throws TableAlreadyExistException {
        String branch = getBranch(tableDescriptor);
        validateLakeTablePath(tablePath, branch, context);
        // then, create the table
        Schema paimonSchema = toPaimonSchema(tableDescriptor);
        try {
            createTable(tablePath, branch, paimonSchema, context);
        } catch (Catalog.DatabaseNotExistException e) {
            // create database
            createDatabase(tablePath.getDatabaseName());
            try {
                createTable(tablePath, branch, paimonSchema, context);
            } catch (Catalog.DatabaseNotExistException t) {
                // shouldn't happen in normal cases
                throw new RuntimeException(
                        String.format(
                                "Fail to create table %s in Paimon, because "
                                        + "Database %s still doesn't exist although create database "
                                        + "successfully, please try again.",
                                tablePath, tablePath.getDatabaseName()));
            }
        }
    }

    @Override
    public void alterTable(TablePath tablePath, List<TableChange> tableChanges, Context context)
            throws TableNotExistException {
        String branch = getBranch(context.getExpectedTable());
        boolean changingBranch =
                tableChanges.stream()
                        .anyMatch(
                                change ->
                                        LakeTableUtil.getLakeTablePathOptionKey(change)
                                                .filter(
                                                        ConfigOptions.TABLE_DATALAKE_BRANCH.key()
                                                                ::equals)
                                                .isPresent());
        if (changingBranch) {
            // Validate the old destination before any mutation, including while lake tiering is
            // disabled.
            if (!context.getCurrentLakeSnapshotId().isPresent()) {
                TableDescriptor currentTable =
                        checkNotNull(
                                context.getCurrentTable(),
                                "Current table must be provided when altering a Fluss table.");
                try {
                    paimonCatalog.getTable(toPaimon(tablePath, getBranch(currentTable)));
                } catch (Catalog.TableNotExistException e) {
                    throw new TableNotExistException("Table " + tablePath + " does not exist.");
                }
            }
            throw invalidCreateTimeOnlyOptionChangeException(
                    ConfigOptions.TABLE_DATALAKE_BRANCH.key());
        }
        // Apply the bucket count rescale separately so the schema-compat branches below cannot
        // swallow it.
        Integer newBucketCount = null;
        List<TableChange> remainingChanges = new ArrayList<>(tableChanges.size());
        for (TableChange tableChange : tableChanges) {
            if (tableChange instanceof TableChange.ModifyBucketCount) {
                newBucketCount = ((TableChange.ModifyBucketCount) tableChange).getNewBucketCount();
                if (newBucketCount <= 0) {
                    throw new InvalidAlterTableException(
                            "Invalid value for '" + BUCKET_NUM_PROPERTY + "': " + newBucketCount);
                }
            } else {
                remainingChanges.add(tableChange);
            }
        }
        if (newBucketCount != null) {
            applyBucketCountChange(tablePath, branch, newBucketCount);
        }
        if (remainingChanges.isEmpty()) {
            return;
        }
        try {
            Table table = paimonCatalog.getTable(toPaimon(tablePath, branch));
            FileStoreTable fileStoreTable = (FileStoreTable) table;
            List<TableChange> changesToApply =
                    validateAndFilterPaimonPathChanges(fileStoreTable.location(), remainingChanges);

            // Avoid creating a new Paimon schema version for a path-only no-op.
            if (changesToApply.isEmpty()) {
                return;
            }

            TableSchema currentPaimonSchema = fileStoreTable.schema();

            List<SchemaChange> paimonSchemaChanges;
            if (isPaimonSchemaCompatible(
                    currentPaimonSchema,
                    TableSchema.create(0, toPaimonSchema(context.getCurrentTable())))) {
                // if the paimon schema is same as current fluss schema, directly apply all the
                // changes.
                paimonSchemaChanges = toPaimonSchemaChanges(table, changesToApply);
            } else if (isPaimonSchemaCompatible(
                    currentPaimonSchema,
                    TableSchema.create(0, toPaimonSchema(context.getExpectedTable())))) {
                // if the schema is same as applied fluss schema , skip adding columns.
                paimonSchemaChanges =
                        toPaimonSchemaChanges(
                                table,
                                changesToApply.stream()
                                        .filter(
                                                tableChange ->
                                                        !(tableChange
                                                                instanceof TableChange.AddColumn))
                                        .collect(Collectors.toList()));
            } else {
                throw new InvalidAlterTableException(
                        String.format(
                                "Paimon schema is not compatible with Fluss schema: "
                                        + "Paimon schema: %s, Fluss schema: %s. "
                                        + "therefore you need to add the diff columns all at once, "
                                        + "rather than applying other table changes: %s.",
                                currentPaimonSchema,
                                context.getCurrentTable().getSchema(),
                                remainingChanges));
            }

            // Retried additions must also be checked when Paimon already contains the columns.
            for (TableChange tableChange : changesToApply) {
                if (tableChange instanceof TableChange.AddColumn) {
                    validateAddedColumnAggregation(
                            tablePath,
                            fileStoreTable,
                            (TableChange.AddColumn) tableChange,
                            paimonSchemaChanges);
                }
            }
            if (!paimonSchemaChanges.isEmpty()) {
                paimonCatalog.alterTable(toPaimon(tablePath, branch), paimonSchemaChanges, false);
            }
        } catch (Catalog.ColumnAlreadyExistException | Catalog.ColumnNotExistException e) {
            // This shouldn't happen for AddColumn operations
            throw new InvalidAlterTableException(e.getMessage(), e);
        } catch (Catalog.TableNotExistException e) {
            throw new TableNotExistException("Table " + tablePath + " does not exist.");
        }
    }

    private static List<TableChange> validateAndFilterPaimonPathChanges(
            Path currentLocation, List<TableChange> tableChanges) {
        List<TableChange> changesToApply = new ArrayList<>(tableChanges.size());

        // Paimon path and lake path mapping options are create-time-only.
        for (TableChange tableChange : tableChanges) {
            if (tableChange instanceof TableChange.SetOption) {
                TableChange.SetOption setOption = (TableChange.SetOption) tableChange;
                String optionKey = setOption.getKey();
                if (isPathMappingOption(optionKey)) {
                    throw invalidCreateTimeOnlyOptionChangeException(optionKey);
                } else if (PAIMON_PATH_KEY.equals(optionKey)) {
                    if (currentLocation.equals(new Path(setOption.getValue()))) {
                        continue;
                    }
                    throw invalidCreateTimeOnlyOptionChangeException(optionKey);
                }
            } else if (tableChange instanceof TableChange.ResetOption) {
                TableChange.ResetOption resetOption = (TableChange.ResetOption) tableChange;
                String optionKey = resetOption.getKey();
                if (isPathMappingOption(optionKey) || PAIMON_PATH_KEY.equals(optionKey)) {
                    throw invalidCreateTimeOnlyOptionChangeException(optionKey);
                }
            }
            changesToApply.add(tableChange);
        }

        return changesToApply;
    }

    private static boolean isPathMappingOption(String optionKey) {
        return ConfigOptions.TABLE_DATALAKE_DATABASE_NAME.key().equals(optionKey)
                || ConfigOptions.TABLE_DATALAKE_TABLE_NAME.key().equals(optionKey)
                || ConfigOptions.TABLE_DATALAKE_BRANCH.key().equals(optionKey);
    }

    /**
     * Prevents an existing Paimon table from being rebound to a different physical path.
     *
     * <p>For a disabled Fluss table, the current path may only be a candidate resolved from its
     * options. When the requested path differs, the current Paimon table must exist before the
     * mapping is treated as immutable. This still allows a custom path to be configured when lake
     * storage is enabled for the first time.
     */
    private void validateLakeTablePath(
            TablePath targetLakeTablePath, @Nullable String branch, Context context) {
        TablePath currentLakeTablePath = context.getCurrentLakeTablePath();
        if (context.isCreatingFlussTable() || currentLakeTablePath == null) {
            return;
        }
        TableDescriptor currentTable =
                checkNotNull(
                        context.getCurrentTable(),
                        "Current table must be provided when altering a Fluss table.");
        String currentBranch = getBranch(currentTable);
        Identifier currentIdentifier = toPaimon(currentLakeTablePath, currentBranch);
        Identifier targetIdentifier = toPaimon(targetLakeTablePath, branch);
        if (currentIdentifier.equals(targetIdentifier)) {
            // Re-enable the existing mapping without querying Paimon.
            return;
        }

        boolean changingBranch =
                !currentIdentifier
                        .getBranchNameOrDefault()
                        .equals(targetIdentifier.getBranchNameOrDefault());
        if (changingBranch && context.getCurrentLakeSnapshotId().isPresent()) {
            throw invalidCreateTimeOnlyOptionChangeException(
                    ConfigOptions.TABLE_DATALAKE_BRANCH.key());
        }

        try {
            // An existing table at the current path proves that the mapping has already been used.
            paimonCatalog.getTable(currentIdentifier);
            if (changingBranch) {
                throw invalidCreateTimeOnlyOptionChangeException(
                        ConfigOptions.TABLE_DATALAKE_BRANCH.key());
            }
            throw new InvalidAlterTableException(
                    String.format(
                            "The Paimon table path can only be altered before the Paimon table "
                                    + "is created. Current path: %s, target path: %s.",
                            currentLakeTablePath, targetLakeTablePath));
        } catch (Catalog.TableNotExistException e) {
            // The Paimon table has not been created, so the mapping can still be configured.
        }
    }

    private static InvalidAlterTableException invalidCreateTimeOnlyOptionChangeException(
            String optionKey) {
        return new InvalidAlterTableException(
                String.format(
                        "'%s' can only be altered before the Paimon table is created.", optionKey));
    }

    @Nullable
    private static String getBranch(TableDescriptor descriptor) {
        return Configuration.fromMap(descriptor.getProperties())
                .getOptional(ConfigOptions.TABLE_DATALAKE_BRANCH)
                .orElse(null);
    }

    private void createTable(
            TablePath tablePath, @Nullable String branch, Schema schema, Context context)
            throws Catalog.DatabaseNotExistException {
        Identifier paimonPath = toPaimon(tablePath, branch);
        String branchName = paimonPath.getBranchNameOrDefault();
        if (!BranchManager.isMainBranch(branchName)) {
            BranchManager.validateBranch(branchName);
            try {
                createBranchIfAbsent(paimonPath, schema, context);
                validateExistingTable(tablePath, paimonPath, schema, context);
            } catch (Catalog.TableNotExistException e) {
                throw new InvalidTableException(
                        "Failed to create Paimon branch "
                                + paimonPath.getEscapedFullName()
                                + ": the table or branch no longer exists.");
            }
            return;
        }
        // Paimon requires a table identifier without an explicit branch when creating a table.
        paimonPath = toPaimon(tablePath);
        if (context.getCurrentLakeSnapshotId().isPresent()) {
            try {
                validateExistingTable(tablePath, paimonPath, schema, context);
            } catch (Catalog.TableNotExistException e) {
                throw new InvalidAlterTableException(
                        "Cannot recreate missing Paimon table "
                                + paimonPath.getEscapedFullName()
                                + " because Fluss already has a registered lake snapshot.",
                        e);
            }
            return;
        }
        try {
            // not ignore if table exists
            paimonCatalog.createTable(paimonPath, schema, false);
        } catch (Catalog.TableAlreadyExistException e) {
            try {
                validateExistingTable(tablePath, paimonPath, schema, context);
            } catch (Catalog.TableNotExistException tableNotExistException) {
                // shouldn't happen in normal cases
                throw new InvalidAlterTableException(
                        String.format(
                                "Failed to create table %s in Paimon. The table already existed "
                                        + "during the initial creation attempt, but subsequently "
                                        + "could not be found when trying to get it. "
                                        + "Please check whether the Paimon table was manually deleted, and try again.",
                                tablePath));
            }
        }
    }

    private void createBranchIfAbsent(Identifier branchIdentifier, Schema schema, Context context)
            throws Catalog.TableNotExistException, Catalog.DatabaseNotExistException {
        try {
            paimonCatalog.getTable(branchIdentifier);
        } catch (Catalog.TableNotExistException e) {
            if (context.getCurrentLakeSnapshotId().isPresent()) {
                throw new InvalidAlterTableException(
                        "Cannot recreate missing Paimon branch "
                                + branchIdentifier.getEscapedFullName()
                                + " because Fluss already has a registered lake snapshot.");
            }
            Identifier tableIdentifier =
                    Identifier.create(
                            branchIdentifier.getDatabaseName(), branchIdentifier.getTableName());
            try {
                paimonCatalog.createTable(tableIdentifier, schema, false);
            } catch (Catalog.TableAlreadyExistException ignored) {
                // An existing main table may contain data; only the target branch must be empty.
            }
            FileStoreTable table = (FileStoreTable) paimonCatalog.getTable(tableIdentifier);
            validateSchemaCompatibility(tableIdentifier, table.schema(), schema);
            // Create an empty branch rather than copying a snapshot from the main branch.
            table.branchManager().createBranch(branchIdentifier.getBranchNameOrDefault(), true);
        }
    }

    private void validateExistingTable(
            TablePath tablePath, Identifier identifier, Schema schema, Context context)
            throws Catalog.TableNotExistException {
        FileStoreTable table = (FileStoreTable) paimonCatalog.getTable(identifier);
        TableSchema existingSchema = table.schema();
        validateSchemaCompatibility(identifier, existingSchema, schema);
        // If creating a new Fluss table, ensure the lake table is empty.
        if (context.isCreatingFlussTable()) {
            checkTableIsEmpty(tablePath, table);
        } else {
            // Enable an existing Fluss table only if Paimon has no data changes after
            // its registered snapshot; subsequent compaction snapshots are safe.
            validateSnapshotForEnablement(
                    tablePath, table, context.getCurrentLakeSnapshotId().orElse(null));
        }
    }

    private static void validateSchemaCompatibility(
            Identifier identifier, TableSchema existingSchema, Schema schema) {
        if (!isPaimonSchemaCompatible(existingSchema, TableSchema.create(0, schema))) {
            throw new TableAlreadyExistException(
                    String.format(
                            "The table %s already exists in Paimon catalog, but the table schema is not compatible. "
                                    + "Existing schema: %s, new schema: %s. "
                                    + "Please first drop the table in Paimon catalog or use a new table name.",
                            identifier.getEscapedFullName(), existingSchema.toSchema(), schema));
        }
    }

    private static void validateSnapshotForEnablement(
            TablePath tablePath,
            FileStoreTable fileStoreTable,
            @Nullable Long registeredLakeSnapshotId) {
        SnapshotManager snapshotManager = fileStoreTable.snapshotManager();
        Long latestPaimonSnapshotId = snapshotManager.latestSnapshotId();
        if (registeredLakeSnapshotId != null
                && !snapshotManager.snapshotExists(registeredLakeSnapshotId)) {
            throw invalidSnapshotForEnablement(
                    tablePath,
                    registeredLakeSnapshotId,
                    latestPaimonSnapshotId,
                    "The registered Paimon snapshot has expired");
        }
        if (Objects.equals(registeredLakeSnapshotId, latestPaimonSnapshotId)) {
            return;
        }

        // Equal IDs have returned, so a null here means only one side has a snapshot.
        if (registeredLakeSnapshotId == null || latestPaimonSnapshotId == null) {
            throw invalidSnapshotForEnablement(
                    tablePath,
                    registeredLakeSnapshotId,
                    latestPaimonSnapshotId,
                    "Fluss and Paimon snapshot IDs are inconsistent");
        }

        if (registeredLakeSnapshotId > latestPaimonSnapshotId) {
            throw invalidSnapshotForEnablement(
                    tablePath,
                    registeredLakeSnapshotId,
                    latestPaimonSnapshotId,
                    "Fluss and Paimon snapshot IDs are inconsistent");
        }

        // Subsequent snapshots must exist and must not change data.
        for (long snapshotId = latestPaimonSnapshotId;
                snapshotId > registeredLakeSnapshotId;
                snapshotId--) {
            if (!snapshotManager.snapshotExists(snapshotId)) {
                throw invalidSnapshotForEnablement(
                        tablePath,
                        registeredLakeSnapshotId,
                        latestPaimonSnapshotId,
                        String.format("Paimon snapshot %s is missing", snapshotId));
            }
            if (isDataChangeSnapshot(snapshotManager.snapshot(snapshotId))) {
                throw invalidSnapshotForEnablement(
                        tablePath,
                        registeredLakeSnapshotId,
                        latestPaimonSnapshotId,
                        String.format("Paimon snapshot %s changed table data", snapshotId));
            }
        }
    }

    private static InvalidAlterTableException invalidSnapshotForEnablement(
            TablePath tablePath,
            @Nullable Long registeredLakeSnapshotId,
            @Nullable Long latestPaimonSnapshotId,
            String reason) {
        return new InvalidAlterTableException(
                String.format(
                        "Cannot enable datalake on existing Paimon table %s: %s. "
                                + "Fluss snapshot: %s, Paimon latest snapshot: %s.",
                        tablePath,
                        reason,
                        registeredLakeSnapshotId == null
                                ? "none"
                                : String.valueOf(registeredLakeSnapshotId),
                        latestPaimonSnapshotId == null ? "none" : latestPaimonSnapshotId));
    }

    private static boolean isDataChangeSnapshot(Snapshot snapshot) {
        return snapshot.commitKind() == Snapshot.CommitKind.APPEND
                || snapshot.commitKind() == Snapshot.CommitKind.OVERWRITE;
    }

    private void createDatabase(String databaseName) {
        try {
            // ignore if exists
            paimonCatalog.createDatabase(databaseName, true);
        } catch (Catalog.DatabaseAlreadyExistException e) {
            // do nothing, shouldn't throw since ignoreIfExists
        }
    }

    private void applyBucketCountChange(
            TablePath tablePath, @Nullable String branch, int newBucketCount)
            throws TableNotExistException {
        // Bypass toPaimonSchemaChanges (which rejects Paimon's own BUCKET key via
        // PAIMON_UNSETTABLE_OPTIONS) and set BUCKET directly.
        List<SchemaChange> changes =
                Collections.singletonList(
                        SchemaChange.setOption(
                                CoreOptions.BUCKET.key(), String.valueOf(newBucketCount)));
        try {
            paimonCatalog.alterTable(toPaimon(tablePath, branch), changes, false);
        } catch (Catalog.TableNotExistException e) {
            throw new TableNotExistException("Table " + tablePath + " does not exist.");
        } catch (Catalog.ColumnAlreadyExistException | Catalog.ColumnNotExistException e) {
            throw new InvalidAlterTableException(e.getMessage(), e);
        }
    }

    @Override
    public void close() {
        IOUtils.closeQuietly(paimonCatalog, "paimon catalog");
    }
}
