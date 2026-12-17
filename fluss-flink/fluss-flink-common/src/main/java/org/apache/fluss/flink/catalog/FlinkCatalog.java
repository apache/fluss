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

package org.apache.fluss.flink.catalog;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.flink.FlinkConnectorOptions;
import org.apache.fluss.flink.adapter.CatalogTableAdapter;
import org.apache.fluss.flink.functions.bitmap.RbAndAggFunction;
import org.apache.fluss.flink.functions.bitmap.RbAndFunction;
import org.apache.fluss.flink.functions.bitmap.RbAndNotFunction;
import org.apache.fluss.flink.functions.bitmap.RbBuildAggFunction;
import org.apache.fluss.flink.functions.bitmap.RbBuildFunction;
import org.apache.fluss.flink.functions.bitmap.RbCardinalityFunction;
import org.apache.fluss.flink.functions.bitmap.RbContainsFunction;
import org.apache.fluss.flink.functions.bitmap.RbOrAggFunction;
import org.apache.fluss.flink.functions.bitmap.RbOrFunction;
import org.apache.fluss.flink.functions.bitmap.RbToArrayFunction;
import org.apache.fluss.flink.functions.bitmap.RbXorAggFunction;
import org.apache.fluss.flink.functions.bitmap.RbXorFunction;
import org.apache.fluss.flink.lake.LakeFlinkCatalog;
import org.apache.fluss.flink.procedure.FlussProcedureContext;
import org.apache.fluss.flink.procedure.ProcedureManager;
import org.apache.fluss.flink.source.IndexFlinkTableSource;
import org.apache.fluss.flink.utils.CatalogExceptionUtils;
import org.apache.fluss.flink.utils.FlinkAggFunctionParser;
import org.apache.fluss.flink.utils.FlinkConversions;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.DatabaseChange;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.IOUtils;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogDatabase;
import org.apache.flink.table.catalog.CatalogDatabaseImpl;
import org.apache.flink.table.catalog.CatalogFunction;
import org.apache.flink.table.catalog.CatalogFunctionImpl;
import org.apache.flink.table.catalog.CatalogMaterializedTable;
import org.apache.flink.table.catalog.CatalogPartition;
import org.apache.flink.table.catalog.CatalogPartitionSpec;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.CatalogView;
import org.apache.flink.table.catalog.FunctionLanguage;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogBaseTable;
import org.apache.flink.table.catalog.ResolvedCatalogMaterializedTable;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.DatabaseAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.DatabaseNotEmptyException;
import org.apache.flink.table.catalog.exceptions.DatabaseNotExistException;
import org.apache.flink.table.catalog.exceptions.FunctionAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.FunctionNotExistException;
import org.apache.flink.table.catalog.exceptions.PartitionAlreadyExistsException;
import org.apache.flink.table.catalog.exceptions.PartitionNotExistException;
import org.apache.flink.table.catalog.exceptions.PartitionSpecInvalidException;
import org.apache.flink.table.catalog.exceptions.ProcedureNotExistException;
import org.apache.flink.table.catalog.exceptions.TableAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.table.catalog.exceptions.TableNotPartitionedException;
import org.apache.flink.table.catalog.exceptions.TablePartitionedException;
import org.apache.flink.table.catalog.stats.CatalogColumnStatistics;
import org.apache.flink.table.catalog.stats.CatalogTableStatistics;
import org.apache.flink.table.expressions.Expression;
import org.apache.flink.table.factories.Factory;
import org.apache.flink.table.procedures.Procedure;
import org.apache.flink.table.types.AbstractDataType;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.flink.table.api.DataTypes.BIGINT;
import static org.apache.flink.table.api.DataTypes.INT;
import static org.apache.flink.table.api.DataTypes.STRING;
import static org.apache.flink.table.api.DataTypes.TIMESTAMP_LTZ;
import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.fluss.config.ConfigOptions.BOOTSTRAP_SERVERS;
import static org.apache.fluss.flink.FlinkConnectorOptions.ALTER_DISALLOW_OPTIONS;
import static org.apache.fluss.flink.FlinkConnectorOptions.SECONDARY_INDEX_PREFIX;
import static org.apache.fluss.flink.adapter.SchemaAdapter.supportIndex;
import static org.apache.fluss.flink.adapter.SchemaAdapter.withIndex;
import static org.apache.fluss.flink.utils.CatalogExceptionUtils.isPartitionAlreadyExists;
import static org.apache.fluss.flink.utils.CatalogExceptionUtils.isPartitionInvalid;
import static org.apache.fluss.flink.utils.CatalogExceptionUtils.isPartitionNotExist;
import static org.apache.fluss.flink.utils.CatalogExceptionUtils.isTableInvalid;
import static org.apache.fluss.flink.utils.CatalogExceptionUtils.isTableNotExist;
import static org.apache.fluss.flink.utils.CatalogExceptionUtils.isTableNotPartitioned;
import static org.apache.fluss.flink.utils.FlinkConversions.toFlussDatabase;

/**
 * A Flink Catalog for fluss.
 *
 * <p>Currently, this class must extend the internal Flink class {@link AbstractCatalog} because an
 * incompatibility bug ( <a
 * href="https://issues.apache.org/jira/browse/FLINK-38030">FLINK-38030</a>) in flink 2.0.0.
 *
 * <p>TODO: Once this issue is resolved in a future version of Flink (likely 2.1+), refactor this
 * class to implement the public interface {@link org.apache.flink.table.catalog.Catalog} instead of
 * extending the internal class {@link AbstractCatalog}.
 */
public class FlinkCatalog extends AbstractCatalog {

    public static final String LAKE_TABLE_SPLITTER = "$lake";
    static final String INDEXES_TABLE_SUFFIX = "$indexes";
    static final String INDEX_TABLE_SPLITTER = "$index$";
    public static final String STREAM_TABLE_SUFFIX = "$stream";
    public static final String CHANGELOG_TABLE_SUFFIX = "$changelog";
    public static final String BINLOG_TABLE_SUFFIX = "$binlog";
    public static final String BUCKETS_TABLE_SUFFIX = "$buckets";

    private static final String FLUSS_CONF_PREFIX = "fluss.";

    static final String LAKE_TABLE_DATABASE_NAME_OPTION =
            FLUSS_CONF_PREFIX + ConfigOptions.TABLE_DATALAKE_DATABASE_NAME.key();
    static final String LAKE_TABLE_NAME_OPTION =
            FLUSS_CONF_PREFIX + ConfigOptions.TABLE_DATALAKE_TABLE_NAME.key();

    static final String LAKE_TABLE_BRANCH_OPTION =
            FLUSS_CONF_PREFIX + ConfigOptions.TABLE_DATALAKE_BRANCH.key();

    protected final ClassLoader classLoader;

    protected final String catalogName;
    protected final String defaultDatabase;
    protected final String bootstrapServers;
    protected final Map<String, String> securityConfigs;
    private final Map<String, String> fileSystemConfigs;
    protected final LakeFlinkCatalog lakeFlinkCatalog;
    protected volatile Map<String, String> lakeCatalogProperties;
    protected final Supplier<Map<String, String>> lakeCatalogPropertiesSupplier;
    protected Connection connection;
    protected Admin admin;

    private static final Map<String, String> BUILTIN_BITMAP_FUNCTIONS;

    static {
        Map<String, String> map = new HashMap<>();
        // aggregate functions
        map.put("rb_build_agg", RbBuildAggFunction.class.getName());
        map.put("rb_or_agg", RbOrAggFunction.class.getName());
        map.put("rb_and_agg", RbAndAggFunction.class.getName());
        map.put("rb_xor_agg", RbXorAggFunction.class.getName());
        // scalar functions
        map.put("rb_cardinality", RbCardinalityFunction.class.getName());
        map.put("rb_build", RbBuildFunction.class.getName());
        map.put("rb_contains", RbContainsFunction.class.getName());
        map.put("rb_to_array", RbToArrayFunction.class.getName());
        map.put("rb_or", RbOrFunction.class.getName());
        map.put("rb_and", RbAndFunction.class.getName());
        map.put("rb_xor", RbXorFunction.class.getName());
        map.put("rb_andnot", RbAndNotFunction.class.getName());
        BUILTIN_BITMAP_FUNCTIONS = Collections.unmodifiableMap(map);
    }

    public FlinkCatalog(
            String name,
            String defaultDatabase,
            String bootstrapServers,
            ClassLoader classLoader,
            Map<String, String> securityConfigs,
            Supplier<Map<String, String>> lakeCatalogPropertiesSupplier) {
        this(
                name,
                defaultDatabase,
                bootstrapServers,
                classLoader,
                securityConfigs,
                lakeCatalogPropertiesSupplier,
                Collections.emptyMap(),
                new LakeFlinkCatalog(name, classLoader));
    }

    /** Creates a catalog with explicit filesystem configuration for its client and procedures. */
    public FlinkCatalog(
            String name,
            String defaultDatabase,
            String bootstrapServers,
            ClassLoader classLoader,
            Map<String, String> securityConfigs,
            Supplier<Map<String, String>> lakeCatalogPropertiesSupplier,
            Map<String, String> fileSystemConfigs) {
        this(
                name,
                defaultDatabase,
                bootstrapServers,
                classLoader,
                securityConfigs,
                lakeCatalogPropertiesSupplier,
                fileSystemConfigs,
                new LakeFlinkCatalog(name, classLoader));
    }

    @VisibleForTesting
    public FlinkCatalog(
            String name,
            String defaultDatabase,
            String bootstrapServers,
            ClassLoader classLoader,
            Map<String, String> securityConfigs,
            Supplier<Map<String, String>> lakeCatalogPropertiesSupplier,
            LakeFlinkCatalog lakeFlinkCatalog) {
        this(
                name,
                defaultDatabase,
                bootstrapServers,
                classLoader,
                securityConfigs,
                lakeCatalogPropertiesSupplier,
                Collections.emptyMap(),
                lakeFlinkCatalog);
    }

    private FlinkCatalog(
            String name,
            String defaultDatabase,
            String bootstrapServers,
            ClassLoader classLoader,
            Map<String, String> securityConfigs,
            Supplier<Map<String, String>> lakeCatalogPropertiesSupplier,
            Map<String, String> fileSystemConfigs,
            LakeFlinkCatalog lakeFlinkCatalog) {
        super(name, defaultDatabase);
        this.catalogName = name;
        this.defaultDatabase = defaultDatabase;
        this.bootstrapServers = bootstrapServers;
        this.classLoader = classLoader;
        this.securityConfigs = securityConfigs;
        this.fileSystemConfigs = Collections.unmodifiableMap(new HashMap<>(fileSystemConfigs));
        this.lakeCatalogPropertiesSupplier = lakeCatalogPropertiesSupplier;
        this.lakeFlinkCatalog = lakeFlinkCatalog;
    }

    @Override
    public Optional<Factory> getFactory() {
        return Optional.of(new FlinkTableFactory(lakeFlinkCatalog));
    }

    @Override
    public void open() throws CatalogException {
        connection = ConnectionFactory.createConnection(getFlussConfiguration());
        admin = connection.getAdmin();
        if (!databaseExists(defaultDatabase)) {
            throw new CatalogException(
                    String.format(
                            "The configured default-database '%s' does not exist in the Fluss cluster.",
                            defaultDatabase));
        }
    }

    @Override
    public void close() throws CatalogException {
        IOUtils.closeQuietly(admin, "fluss-admin");
        IOUtils.closeQuietly(connection, "fluss-connection");
        IOUtils.closeQuietly(lakeFlinkCatalog, "fluss-lake-catalog");
    }

    @Override
    public List<String> listDatabases() throws CatalogException {
        try {
            return admin.listDatabases().get();
        } catch (Exception e) {
            throw new CatalogException(
                    String.format("Failed to list all databases in %s", getName()),
                    ExceptionUtils.stripExecutionException(e));
        }
    }

    @Override
    public CatalogDatabase getDatabase(String databaseName)
            throws DatabaseNotExistException, CatalogException {
        if (!databaseExists(databaseName)) {
            throw new DatabaseNotExistException(getName(), databaseName);
        }
        try {
            DatabaseDescriptor databaseDescriptor =
                    admin.getDatabaseInfo(databaseName).get().getDatabaseDescriptor();
            return new CatalogDatabaseImpl(
                    databaseDescriptor.getCustomProperties(),
                    databaseDescriptor.getComment().orElse(null));
        } catch (Exception e) {
            throw new CatalogException(
                    String.format("Failed to get database %s in %s", databaseName, getName()),
                    ExceptionUtils.stripExecutionException(e));
        }
    }

    @Override
    public boolean databaseExists(String databaseName) throws CatalogException {
        try {
            return admin.databaseExists(databaseName).get();
        } catch (Exception e) {
            throw new CatalogException(
                    String.format(
                            "Failed to check if database %s exists in %s", databaseName, getName()),
                    ExceptionUtils.stripExecutionException(e));
        }
    }

    @Override
    public void createDatabase(
            String databaseName, CatalogDatabase database, boolean ignoreIfExists)
            throws DatabaseAlreadyExistException, CatalogException {
        try {
            admin.createDatabase(databaseName, toFlussDatabase(database), ignoreIfExists).get();
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (CatalogExceptionUtils.isDatabaseAlreadyExist(t)) {
                throw new DatabaseAlreadyExistException(getName(), databaseName);
            } else {
                throw new CatalogException(
                        String.format(
                                "Failed to create database %s in %s", databaseName, getName()),
                        t);
            }
        }
    }

    @Override
    public void dropDatabase(String databaseName, boolean ignoreIfNotExists, boolean cascade)
            throws DatabaseNotExistException, DatabaseNotEmptyException, CatalogException {
        try {
            admin.dropDatabase(databaseName, ignoreIfNotExists, cascade).get();
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (CatalogExceptionUtils.isDatabaseNotExist(t)) {
                throw new DatabaseNotExistException(getName(), databaseName);
            } else if (CatalogExceptionUtils.isDatabaseNotEmpty(t)) {
                throw new DatabaseNotEmptyException(getName(), databaseName);
            } else {
                throw new CatalogException(
                        String.format("Failed to drop database %s in %s", databaseName, getName()),
                        t);
            }
        }
    }

    @Override
    public void alterDatabase(
            String databaseName, CatalogDatabase catalogDatabase, boolean ignoreIfNotExists)
            throws DatabaseNotExistException, CatalogException {
        try {
            // Get current database info
            DatabaseDescriptor currentDescriptor =
                    admin.getDatabaseInfo(databaseName).get().getDatabaseDescriptor();

            List<DatabaseChange> databaseChanges = new ArrayList<>();

            // Check comment changes
            String oldComment = currentDescriptor.getComment().orElse(null);
            String newComment = catalogDatabase.getComment();
            if (!Objects.equals(oldComment, newComment)) {
                databaseChanges.add(DatabaseChange.updateComment(newComment));
            }

            // Check custom properties changes
            Map<String, String> oldProps = currentDescriptor.getCustomProperties();
            Map<String, String> newProps = catalogDatabase.getProperties();

            newProps.forEach(
                    (k, v) -> {
                        if (!oldProps.containsKey(k) || !oldProps.get(k).equals(v)) {
                            databaseChanges.add(DatabaseChange.set(k, v));
                        }
                    });

            oldProps.keySet()
                    .forEach(
                            (k) -> {
                                if (!newProps.containsKey(k)) {
                                    databaseChanges.add(DatabaseChange.reset(k));
                                }
                            });

            admin.alterDatabase(databaseName, databaseChanges, ignoreIfNotExists).get();
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (CatalogExceptionUtils.isDatabaseNotExist(t)) {
                if (!ignoreIfNotExists) {
                    throw new DatabaseNotExistException(getName(), databaseName);
                }
            } else {
                throw new CatalogException(
                        String.format("Failed to alter database %s in %s", databaseName, getName()),
                        t);
            }
        }
    }

    @Override
    public List<String> listTables(String databaseName)
            throws DatabaseNotExistException, CatalogException {
        try {
            return admin.listTables(databaseName).get();
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (CatalogExceptionUtils.isDatabaseNotExist(t)) {
                throw new DatabaseNotExistException(getName(), databaseName);
            }
            throw new CatalogException(
                    String.format(
                            "Failed to list all tables in database %s in %s",
                            databaseName, getName()),
                    t);
        }
    }

    @Override
    public List<String> listViews(String s) throws DatabaseNotExistException, CatalogException {
        return Collections.emptyList();
    }

    /**
     * Lists the names of all materialized tables in the given database.
     *
     * <p>Flink 2.2 added this method to {@code Catalog} for {@code SHOW MATERIALIZED TABLES}. It is
     * declared without {@code @Override} so that the class still compiles against older Flink
     * versions, which never call it.
     *
     * @throws DatabaseNotExistException if the database does not exist
     */
    public List<String> listMaterializedTables(String databaseName)
            throws DatabaseNotExistException, CatalogException {
        List<String> tableNames = listTables(databaseName);
        List<CompletableFuture<TableInfo>> tableInfoFutures = new ArrayList<>(tableNames.size());
        for (String tableName : tableNames) {
            tableInfoFutures.add(admin.getTableInfo(TablePath.of(databaseName, tableName)));
        }

        List<String> materializedTables = new ArrayList<>();
        for (int i = 0; i < tableNames.size(); i++) {
            try {
                if (FlinkConversions.isMaterializedTable(tableInfoFutures.get(i).get())) {
                    materializedTables.add(tableNames.get(i));
                }
            } catch (Exception e) {
                Throwable t = ExceptionUtils.stripExecutionException(e);
                // the table may have been dropped after it was listed
                if (!isTableNotExist(t)) {
                    throw new CatalogException(
                            String.format(
                                    "Failed to list materialized tables in database %s in %s",
                                    databaseName, getName()),
                            t);
                }
            }
        }
        return materializedTables;
    }

    @Override
    public CatalogBaseTable getTable(ObjectPath objectPath)
            throws TableNotExistException, CatalogException {
        // may be should be as a datalake table
        String tableName = objectPath.getObjectName();

        // Check if this is a Fluss virtual table. Lake table routing takes precedence so that,
        // for example, "orders$lake$buckets" is delegated to the lake catalog.
        String suffix = indexSuffix(tableName);
        if (suffix != null) {
            return getVirtualIndexTable(objectPath, suffix);
        }
        if (tableName.endsWith(CHANGELOG_TABLE_SUFFIX) && !isLakeTableName(tableName)) {
            return getVirtualChangelogTable(objectPath);
        } else if (tableName.endsWith(BINLOG_TABLE_SUFFIX) && !isLakeTableName(tableName)) {
            return getVirtualBinlogTable(objectPath);
        } else if (tableName.endsWith(BUCKETS_TABLE_SUFFIX) && !isLakeTableName(tableName)) {
            return getVirtualBucketsTable(objectPath);
        }

        TablePath tablePath = toPhysicalTablePath(objectPath);
        try {
            TableInfo tableInfo;
            if (isLakeTableName(tableName)) {
                TablePath flussTablePath =
                        TablePath.of(
                                objectPath.getDatabaseName(),
                                tableName.split("\\" + LAKE_TABLE_SPLITTER)[0]);
                tableInfo = admin.getTableInfo(flussTablePath).get();
                // we need to make sure the table enable datalake
                if (!tableInfo.getTableConfig().isDataLakeEnabled()) {
                    throw new UnsupportedOperationException(
                            String.format(
                                    "Table %s is not datalake enabled.",
                                    TablePath.of(
                                            objectPath.getDatabaseName(),
                                            tableName.split("\\" + LAKE_TABLE_SPLITTER)[0])));
                }
                TablePath lakeTablePath = tableInfo.getLakeTablePath();
                String lakeObjectName =
                        resolveToLakeObjectName(
                                lakeTablePath.getTableName(),
                                tableName,
                                tableInfo.getTableConfig().getDataLakeFormat().orElse(null),
                                tableInfo.getTableConfig().getDataLakeBranch().orElse(null));

                CatalogBaseTable lakeTable =
                        getLakeTable(
                                lakeTablePath.getDatabaseName(),
                                lakeObjectName,
                                tableInfo.getProperties(),
                                getLakeCatalogProperties());
                return withResolvedLakeTablePath(
                        lakeTable,
                        flussTablePath,
                        lakeTablePath,
                        tableInfo.getTableConfig().getDataLakeBranch().orElse(null));
            } else {
                tableInfo = admin.getTableInfo(tablePath).get();
            }

            // should be as a fluss table
            CatalogBaseTable catalogBaseTable = FlinkConversions.toFlinkTable(tableInfo);
            // add bootstrap servers option
            Map<String, String> newOptions = new HashMap<>(catalogBaseTable.getOptions());
            newOptions.put(BOOTSTRAP_SERVERS.key(), bootstrapServers);
            newOptions.putAll(securityConfigs);
            // add lake properties
            if (tableInfo.getTableConfig().isDataLakeEnabled()) {
                for (Map.Entry<String, String> lakePropertyEntry :
                        getLakeCatalogProperties().entrySet()) {
                    String key = "table.datalake." + lakePropertyEntry.getKey();
                    newOptions.put(key, lakePropertyEntry.getValue());
                }
            }
            if (CatalogBaseTable.TableKind.TABLE == catalogBaseTable.getTableKind()) {
                CatalogTable table = ((CatalogTable) catalogBaseTable).copy(newOptions);
                if (supportIndex()) {
                    table = wrapWithIndexes(table, tableInfo);
                }
                return table;
            } else if (CatalogBaseTable.TableKind.MATERIALIZED_TABLE
                    == catalogBaseTable.getTableKind()) {
                return ((CatalogMaterializedTable) catalogBaseTable).copy(newOptions);
            } else {
                throw new CatalogException(
                        String.format(
                                "Failed to get table %s in %s, only CatalogTable and CatalogMaterializedTable are supported.",
                                objectPath, getName()));
            }
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (isTableNotExist(t)) {
                throw new TableNotExistException(getName(), objectPath);
            } else {
                throw new CatalogException(
                        String.format("Failed to get table %s in %s", objectPath, getName()), t);
            }
        }
    }

    /**
     * Resolves the physical lake object name from a Flink {@code $lake} table name. When no mapped
     * lake table name is provided, the Fluss table name before {@code $lake} is used.
     */
    static String resolveToLakeObjectName(
            @Nullable String mappedLakeTableName,
            String flinkObjectName,
            @Nullable DataLakeFormat lakeFormat,
            @Nullable String branch) {
        int splitterIndex = flinkObjectName.indexOf(LAKE_TABLE_SPLITTER);
        if (splitterIndex < 0) {
            // Already a physical lake object name, such as "orders" or "orders$snapshots".
            return flinkObjectName;
        }

        // "orders$lake" uses "orders" by default, or the configured lake table name when mapped.
        String resolvedLakeTableName =
                mappedLakeTableName == null
                        ? flinkObjectName.substring(0, splitterIndex)
                        : mappedLakeTableName;
        resolvedLakeTableName =
                LakeFlinkCatalog.resolveTableName(lakeFormat, resolvedLakeTableName, branch);

        // Keep everything after "$lake": "orders$lake$snapshots" becomes "orders$snapshots".
        String suffixAfterLakeSplitter =
                flinkObjectName.substring(splitterIndex + LAKE_TABLE_SPLITTER.length());
        return resolvedLakeTableName + suffixAfterLakeSplitter;
    }

    protected CatalogBaseTable getLakeTable(
            String lakeDatabaseName,
            String lakeObjectName,
            Configuration properties,
            Map<String, String> lakeCatalogProperties)
            throws TableNotExistException, CatalogException {
        return lakeFlinkCatalog
                .getLakeCatalog(properties, lakeCatalogProperties)
                .getTable(new ObjectPath(lakeDatabaseName, lakeObjectName));
    }

    private static CatalogBaseTable withResolvedLakeTablePath(
            CatalogBaseTable lakeTable,
            TablePath flussTablePath,
            TablePath lakeTablePath,
            @Nullable String branch) {
        if (!(lakeTable instanceof CatalogTable)
                || (lakeTablePath.equals(flussTablePath) && branch == null)) {
            return lakeTable;
        }

        Map<String, String> options = new HashMap<>(lakeTable.getOptions());
        // Some lake metadata tables do not retain the original Fluss options. Use the resolved lake
        // path as the source of truth for factory identifier resolution.
        options.put(LAKE_TABLE_DATABASE_NAME_OPTION, lakeTablePath.getDatabaseName());
        options.put(LAKE_TABLE_NAME_OPTION, lakeTablePath.getTableName());
        if (branch == null) {
            options.remove(LAKE_TABLE_BRANCH_OPTION);
        } else {
            options.put(LAKE_TABLE_BRANCH_OPTION, branch);
        }
        return ((CatalogTable) lakeTable).copy(options);
    }

    @Override
    public boolean tableExists(ObjectPath objectPath) throws CatalogException {
        // For Fluss virtual tables, check if the base physical table exists.
        TablePath tablePath = toPhysicalTablePath(objectPath);
        try {
            String suffix = indexSuffix(objectPath.getObjectName());
            if (suffix != null && !suffix.equals(INDEXES_TABLE_SUFFIX)) {
                String name = suffix.substring(INDEX_TABLE_SPLITTER.length());
                return admin.getTableInfo(tablePath).get().getSchema().getIndexes().stream()
                        .anyMatch(index -> index.getIndexName().equals(name));
            }
            return admin.tableExists(tablePath).get();
        } catch (Exception e) {
            if (indexSuffix(objectPath.getObjectName()) != null
                    && isTableNotExist(ExceptionUtils.stripExecutionException(e))) {
                return false;
            }
            throw new CatalogException(
                    String.format(
                            "Failed to check if table %s exists in %s", objectPath, getName()),
                    ExceptionUtils.stripExecutionException(e));
        }
    }

    @Override
    public void dropTable(ObjectPath objectPath, boolean ignoreIfNotExists)
            throws TableNotExistException, CatalogException {
        rejectVirtualTableMutation(objectPath, "drop");
        TablePath tablePath = toTablePath(objectPath);
        try {
            admin.dropTable(tablePath, ignoreIfNotExists).get();
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (isTableNotExist(t)) {
                throw new TableNotExistException(getName(), objectPath);
            } else {
                throw new CatalogException(
                        String.format("Failed to drop table %s in %s", objectPath, getName()), t);
            }
        }
    }

    @Override
    public void renameTable(ObjectPath objectPath, String s, boolean b)
            throws TableNotExistException, TableAlreadyExistException, CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void createTable(ObjectPath objectPath, CatalogBaseTable table, boolean ignoreIfExist)
            throws TableAlreadyExistException, DatabaseNotExistException, CatalogException {
        if (table instanceof CatalogView) {
            throw new UnsupportedOperationException(
                    "CREATE [TEMPORARY] VIEW is not supported for Fluss catalog");
        }

        checkArgument(
                table instanceof ResolvedCatalogTable
                        || table instanceof ResolvedCatalogMaterializedTable,
                "table should be resolved");

        TablePath tablePath = toTablePath(objectPath);
        TableDescriptor tableDescriptor =
                FlinkConversions.toFlussTable((ResolvedCatalogBaseTable<?>) table);
        try {
            admin.createTable(tablePath, tableDescriptor, ignoreIfExist).get();
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (CatalogExceptionUtils.isDatabaseNotExist(t)) {
                throw new DatabaseNotExistException(getName(), objectPath.getDatabaseName());
            } else if (CatalogExceptionUtils.isTableAlreadyExist(t)) {
                throw new TableAlreadyExistException(getName(), objectPath);
            } else if (CatalogExceptionUtils.isLakeTableAlreadyExist(t)) {
                throw new CatalogException(t.getMessage(), t);
            } else if (isTableInvalid(t)) {
                throw new InvalidTableException(t.getMessage(), t);
            } else {
                throw new CatalogException(
                        String.format("Failed to create table %s in %s", objectPath, getName()), t);
            }
        }
    }

    @Override
    public void alterTable(
            ObjectPath objectPath,
            CatalogBaseTable newTable,
            List<org.apache.flink.table.catalog.TableChange> tableChanges,
            boolean ignoreIfNotExists)
            throws TableNotExistException, CatalogException {
        rejectVirtualTableMutation(objectPath, "alter");
        TablePath tablePath = toTablePath(objectPath);

        List<TableChange> flussTableChanges =
                tableChanges.stream()
                        .filter(Objects::nonNull)
                        .flatMap(change -> FlinkConversions.toFlussTableChanges(change).stream())
                        .collect(Collectors.toList());

        // some connector options are table storage related, not allowed to alter
        for (TableChange change : flussTableChanges) {
            String key = null;
            if (change instanceof TableChange.SetOption) {
                key = ((TableChange.SetOption) change).getKey();
            } else if (change instanceof TableChange.ResetOption) {
                key = ((TableChange.ResetOption) change).getKey();
            }
            if (key != null
                    && (ALTER_DISALLOW_OPTIONS.contains(key)
                            || FlinkAggFunctionParser.isIgnoreRetractOption(key)
                            || key.startsWith(SECONDARY_INDEX_PREFIX))) {
                throw new CatalogException(
                        "The option '" + key + "' is not supported to alter yet.");
            }
        }

        try {
            admin.alterTable(tablePath, flussTableChanges, ignoreIfNotExists).get();
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (CatalogExceptionUtils.isTableNotExist(t)) {
                throw new TableNotExistException(getName(), objectPath);
            } else if (isTableInvalid(t)) {
                throw new InvalidTableException(t.getMessage(), t);
            } else {
                throw new CatalogException(
                        String.format("Failed to alter table %s in %s", objectPath, getName()), t);
            }
        }
    }

    @Override
    public void alterTable(
            ObjectPath objectPath, CatalogBaseTable newTable, boolean ignoreIfNotExist)
            throws TableNotExistException, CatalogException {
        throw new UnsupportedOperationException(
                "alterTable(objectPath, newTable, ignoreIfNotExist) method is not supported, please upgrade your Flink to 1.18+. ");
    }

    @SuppressWarnings("checkstyle:WhitespaceAround")
    @Override
    public List<CatalogPartitionSpec> listPartitions(ObjectPath objectPath)
            throws TableNotExistException, TableNotPartitionedException, CatalogException {
        List<CatalogPartitionSpec> catalogPartitionSpecs = new ArrayList<>();
        try {
            catalogPartitionSpecs = listPartitions(objectPath, null);
        } catch (TableNotExistException | TableNotPartitionedException | CatalogException e) {
            throw e;
        } catch (PartitionSpecInvalidException t) {
            // do nothing
        }
        return catalogPartitionSpecs;
    }

    @Override
    public List<CatalogPartitionSpec> listPartitions(
            ObjectPath objectPath, CatalogPartitionSpec catalogPartitionSpec)
            throws TableNotExistException, TableNotPartitionedException,
                    PartitionSpecInvalidException, CatalogException {

        if (indexSuffix(objectPath.getObjectName()) != null) {
            throw new TableNotPartitionedException(getName(), objectPath);
        }
        // TODO lake table should support.
        if (isLakeTableName(objectPath.getObjectName())) {
            return Collections.emptyList();
        }

        try {
            // For virtual tables, list partitions of the base physical table.
            TablePath tablePath = toPhysicalTablePath(objectPath);
            List<PartitionInfo> partitionInfos;
            if (catalogPartitionSpec != null) {
                Map<String, String> partitionSpec = catalogPartitionSpec.getPartitionSpec();
                partitionInfos =
                        admin.listPartitionInfos(tablePath, new PartitionSpec(partitionSpec)).get();
            } else {
                partitionInfos = admin.listPartitionInfos(tablePath).get();
            }
            List<CatalogPartitionSpec> catalogPartitionSpecs = new ArrayList<>();
            for (PartitionInfo partitionInfo : partitionInfos) {
                catalogPartitionSpecs.add(
                        new CatalogPartitionSpec(partitionInfo.getPartitionSpec().getSpecMap()));
            }
            return catalogPartitionSpecs;
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (isTableNotExist(t)) {
                throw new TableNotExistException(getName(), objectPath);
            } else if (isTableNotPartitioned(t)) {
                throw new TableNotPartitionedException(getName(), objectPath);
            } else if (isPartitionInvalid(t) && catalogPartitionSpec != null) {
                throw new PartitionSpecInvalidException(
                        getName(), new ArrayList<>(), objectPath, catalogPartitionSpec);
            } else {
                throw new CatalogException(
                        String.format(
                                "Failed to list partitions of table %s in %s, by partitionSpec %s",
                                objectPath, getName(), catalogPartitionSpec),
                        t);
            }
        }
    }

    @Override
    public List<CatalogPartitionSpec> listPartitionsByFilter(
            ObjectPath objectPath, List<Expression> list)
            throws TableNotExistException, TableNotPartitionedException, CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public CatalogPartition getPartition(
            ObjectPath objectPath, CatalogPartitionSpec catalogPartitionSpec)
            throws PartitionNotExistException, CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean partitionExists(ObjectPath objectPath, CatalogPartitionSpec catalogPartitionSpec)
            throws CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void createPartition(
            ObjectPath objectPath,
            CatalogPartitionSpec catalogPartitionSpec,
            CatalogPartition catalogPartition,
            boolean b)
            throws TableNotExistException, TableNotPartitionedException,
                    PartitionSpecInvalidException, PartitionAlreadyExistsException,
                    CatalogException {
        // Virtual tables are read-only; reject partition mutations.
        if (isVirtualTable(objectPath)) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Cannot create partition on read-only virtual table %s in %s. "
                                    + "Please create the partition on the base table instead.",
                            objectPath, getName()));
        }
        TablePath tablePath = toTablePath(objectPath);
        PartitionSpec partitionSpec = new PartitionSpec(catalogPartitionSpec.getPartitionSpec());
        try {
            admin.createPartition(tablePath, partitionSpec, b).get();
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (isTableNotExist(t)) {
                throw new TableNotExistException(getName(), objectPath);
            } else if (isTableNotPartitioned(t)) {
                throw new TableNotPartitionedException(getName(), objectPath);
            } else if (isPartitionInvalid(t)) {
                List<String> partitionKeys = null;
                try {
                    TableInfo tableInfo = admin.getTableInfo(tablePath).get();
                    partitionKeys = tableInfo.getPartitionKeys();
                } catch (Exception ee) {
                    // ignore
                }
                if (partitionKeys != null
                        && !new HashSet<>(partitionKeys)
                                .containsAll(catalogPartitionSpec.getPartitionSpec().keySet())) {
                    // throw specific partition exception if getting partition keys success.
                    throw new PartitionSpecInvalidException(
                            getName(), partitionKeys, objectPath, catalogPartitionSpec, e);
                } else {
                    // throw general exception
                    throw new CatalogException(
                            "The partition value is invalid, " + e.getMessage(), e);
                }
            } else if (isPartitionAlreadyExists(t)) {
                throw new PartitionAlreadyExistsException(
                        getName(), objectPath, catalogPartitionSpec);
            } else {
                throw new CatalogException(
                        String.format(
                                "Failed to create partition with partition spec %s of table %s in %s",
                                catalogPartitionSpec, objectPath, getName()),
                        t);
            }
        }
    }

    @Override
    public void dropPartition(
            ObjectPath objectPath, CatalogPartitionSpec catalogPartitionSpec, boolean b)
            throws PartitionNotExistException, CatalogException {
        // Virtual tables are read-only; reject partition mutations.
        if (isVirtualTable(objectPath)) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Cannot drop partition on read-only virtual table %s in %s. "
                                    + "Please drop the partition on the base table instead.",
                            objectPath, getName()));
        }
        PartitionSpec partitionSpec = new PartitionSpec(catalogPartitionSpec.getPartitionSpec());
        try {
            admin.dropPartition(toTablePath(objectPath), partitionSpec, b).get();
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (isPartitionNotExist(t)) {
                throw new PartitionNotExistException(
                        getName(), objectPath, catalogPartitionSpec, e);
            } else {
                throw new CatalogException(
                        String.format(
                                "Failed to drop partition with partition spec %s of table %s in %s",
                                catalogPartitionSpec, objectPath, getName()),
                        t);
            }
        }
    }

    @Override
    public void alterPartition(
            ObjectPath objectPath,
            CatalogPartitionSpec catalogPartitionSpec,
            CatalogPartition catalogPartition,
            boolean b)
            throws PartitionNotExistException, CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<String> listFunctions(String dbName)
            throws DatabaseNotExistException, CatalogException {
        if (!databaseExists(dbName)) {
            throw new DatabaseNotExistException(getName(), dbName);
        }
        return new ArrayList<>(BUILTIN_BITMAP_FUNCTIONS.keySet());
    }

    @Override
    public boolean functionExists(ObjectPath objectPath) throws CatalogException {
        if (!databaseExists(objectPath.getDatabaseName())) {
            return false;
        }
        return BUILTIN_BITMAP_FUNCTIONS.containsKey(
                objectPath.getObjectName().toLowerCase(Locale.ROOT));
    }

    @Override
    public CatalogFunction getFunction(ObjectPath functionPath)
            throws FunctionNotExistException, CatalogException {
        if (!databaseExists(functionPath.getDatabaseName())) {
            throw new FunctionNotExistException(getName(), functionPath);
        }
        String className =
                BUILTIN_BITMAP_FUNCTIONS.get(functionPath.getObjectName().toLowerCase(Locale.ROOT));
        if (className == null) {
            throw new FunctionNotExistException(getName(), functionPath);
        }
        return new CatalogFunctionImpl(className, FunctionLanguage.JAVA);
    }

    @Override
    public void createFunction(ObjectPath objectPath, CatalogFunction catalogFunction, boolean b)
            throws FunctionAlreadyExistException, DatabaseNotExistException, CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void alterFunction(ObjectPath objectPath, CatalogFunction catalogFunction, boolean b)
            throws FunctionNotExistException, CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void dropFunction(ObjectPath objectPath, boolean b)
            throws FunctionNotExistException, CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public CatalogTableStatistics getTableStatistics(ObjectPath objectPath)
            throws TableNotExistException, CatalogException {
        return CatalogTableStatistics.UNKNOWN;
    }

    @Override
    public CatalogColumnStatistics getTableColumnStatistics(ObjectPath objectPath)
            throws TableNotExistException, CatalogException {
        return CatalogColumnStatistics.UNKNOWN;
    }

    @Override
    public CatalogTableStatistics getPartitionStatistics(
            ObjectPath objectPath, CatalogPartitionSpec catalogPartitionSpec)
            throws PartitionNotExistException, CatalogException {
        return CatalogTableStatistics.UNKNOWN;
    }

    @Override
    public CatalogColumnStatistics getPartitionColumnStatistics(
            ObjectPath objectPath, CatalogPartitionSpec catalogPartitionSpec)
            throws PartitionNotExistException, CatalogException {
        return CatalogColumnStatistics.UNKNOWN;
    }

    @Override
    public void alterTableStatistics(
            ObjectPath objectPath, CatalogTableStatistics catalogTableStatistics, boolean b)
            throws TableNotExistException, CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void alterTableColumnStatistics(
            ObjectPath objectPath, CatalogColumnStatistics catalogColumnStatistics, boolean b)
            throws TableNotExistException, CatalogException, TablePartitionedException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void alterPartitionStatistics(
            ObjectPath objectPath,
            CatalogPartitionSpec catalogPartitionSpec,
            CatalogTableStatistics catalogTableStatistics,
            boolean b)
            throws PartitionNotExistException, CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void alterPartitionColumnStatistics(
            ObjectPath objectPath,
            CatalogPartitionSpec catalogPartitionSpec,
            CatalogColumnStatistics catalogColumnStatistics,
            boolean b)
            throws PartitionNotExistException, CatalogException {
        throw new UnsupportedOperationException();
    }

    protected TablePath toTablePath(ObjectPath objectPath) {
        return TablePath.of(objectPath.getDatabaseName(), objectPath.getObjectName());
    }

    /**
     * Resolves the physical {@link TablePath} for a virtual table or a {@code $stream} read of the
     * base table.
     */
    private TablePath toPhysicalTablePath(ObjectPath objectPath) {
        String tableName = objectPath.getObjectName();
        if (isLakeTableName(tableName)) {
            return TablePath.of(objectPath.getDatabaseName(), tableName);
        } else if (indexSuffix(tableName) != null) {
            tableName = tableName.substring(0, tableName.indexOf('$'));
        } else if (tableName.endsWith(CHANGELOG_TABLE_SUFFIX)) {
            tableName =
                    tableName.substring(0, tableName.length() - CHANGELOG_TABLE_SUFFIX.length());
        } else if (tableName.endsWith(BINLOG_TABLE_SUFFIX)) {
            tableName = tableName.substring(0, tableName.length() - BINLOG_TABLE_SUFFIX.length());
        } else if (tableName.endsWith(BUCKETS_TABLE_SUFFIX)) {
            tableName = tableName.substring(0, tableName.length() - BUCKETS_TABLE_SUFFIX.length());
        } else if (tableName.endsWith(STREAM_TABLE_SUFFIX)) {
            tableName = tableName.substring(0, tableName.length() - STREAM_TABLE_SUFFIX.length());
        }
        return TablePath.of(objectPath.getDatabaseName(), tableName);
    }

    /** Returns whether the given path refers to a read-only Fluss virtual table. */
    private static boolean isVirtualTable(ObjectPath objectPath) {
        return isVirtualTableName(objectPath.getObjectName());
    }

    /** Returns whether the name explicitly selects the Fluss side of a table. */
    static boolean isStreamTableName(String tableName) {
        return !isLakeTableName(tableName) && tableName.endsWith(STREAM_TABLE_SUFFIX);
    }

    static boolean isLakeTableName(String tableName) {
        int sep = tableName.indexOf('$');
        return sep > 0 && tableName.startsWith(LAKE_TABLE_SPLITTER, sep);
    }

    @Nullable
    static String indexSuffix(String tableName) {
        int separator = tableName.indexOf('$');
        if (separator <= 0 || isLakeTableName(tableName)) {
            return null;
        }
        String suffix = tableName.substring(separator);
        return suffix.equals(INDEXES_TABLE_SUFFIX)
                        || (suffix.startsWith(INDEX_TABLE_SPLITTER)
                                && suffix.length() > INDEX_TABLE_SPLITTER.length()
                                && suffix.indexOf('$', INDEX_TABLE_SPLITTER.length()) < 0)
                ? suffix
                : null;
    }

    static boolean isVirtualTableName(String tableName) {
        return !isLakeTableName(tableName)
                && (indexSuffix(tableName) != null
                        || tableName.endsWith(CHANGELOG_TABLE_SUFFIX)
                        || tableName.endsWith(BINLOG_TABLE_SUFFIX)
                        || tableName.endsWith(BUCKETS_TABLE_SUFFIX));
    }

    private void rejectVirtualTableMutation(ObjectPath objectPath, String operation) {
        if (isVirtualTable(objectPath)) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Cannot %s read-only virtual table %s in %s. "
                                    + "Please modify the base table instead.",
                            operation, objectPath, getName()));
        }
    }

    @Override
    public List<String> listProcedures(String dbName)
            throws DatabaseNotExistException, CatalogException {
        if (!databaseExists(dbName)) {
            throw new DatabaseNotExistException(getName(), dbName);
        }
        return ProcedureManager.listProcedures();
    }

    @Override
    public Procedure getProcedure(ObjectPath procedurePath)
            throws ProcedureNotExistException, CatalogException {
        FlussProcedureContext procedureContext =
                new FlussProcedureContext(
                        admin,
                        defaultDatabase,
                        getFlussConfiguration(),
                        getLakeCatalogProperties(),
                        classLoader);
        Optional<Procedure> procedure =
                ProcedureManager.getProcedure(procedureContext, procedurePath);
        if (procedure.isPresent()) {
            return procedure.get();
        } else {
            throw new ProcedureNotExistException(catalogName, procedurePath);
        }
    }

    @VisibleForTesting
    public Map<String, String> getSecurityConfigs() {
        return securityConfigs;
    }

    @VisibleForTesting
    public Map<String, String> getLakeCatalogProperties() {
        if (lakeCatalogProperties == null) {
            synchronized (this) {
                if (lakeCatalogProperties == null) {
                    lakeCatalogProperties = lakeCatalogPropertiesSupplier.get();
                }
            }
        }
        return lakeCatalogProperties;
    }

    @VisibleForTesting
    Configuration getFlussConfiguration() {
        Map<String, String> flussConfigs = new HashMap<>();
        flussConfigs.put(ConfigOptions.BOOTSTRAP_SERVERS.key(), bootstrapServers);
        flussConfigs.putAll(securityConfigs);
        flussConfigs.putAll(fileSystemConfigs);
        return Configuration.fromMap(flussConfigs);
    }

    private CatalogTable wrapWithIndexes(CatalogTable table, TableInfo tableInfo) {

        Optional<Schema.UnresolvedPrimaryKey> pkOp = table.getUnresolvedSchema().getPrimaryKey();
        // If there is no pk, return directly.
        if (!pkOp.isPresent()) {
            return table;
        }

        // Flink rejects duplicate index column lists, even for differently named Fluss indexes.
        Set<List<String>> indexes = new LinkedHashSet<>();
        // Pk is always an index.
        indexes.add(pkOp.get().getColumnNames());

        // Judge whether we can do prefix lookup.
        List<String> bucketKeys = tableInfo.getBucketKeys();
        // For partition table, the physical primary key is the primary key that excludes the
        // partition key
        List<String> physicalPrimaryKeys = tableInfo.getPhysicalPrimaryKeys();
        List<String> indexKeys = new ArrayList<>();
        if (isPrefixList(physicalPrimaryKeys, bucketKeys)) {
            indexKeys.addAll(bucketKeys);
            if (tableInfo.isPartitioned()) {
                indexKeys.addAll(tableInfo.getPartitionKeys());
            }
        }

        if (!indexKeys.isEmpty()) {
            indexes.add(indexKeys);
        }
        // Flink planner indexes (used by Delta Join) require SYNC visibility regardless of
        // lookup.allow-async-index. Global secondary indexes span partitions, so their keys do
        // not append partition columns.
        for (org.apache.fluss.metadata.Schema.Index index : tableInfo.getSchema().getIndexes()) {
            if (index.getIndexType() == IndexType.SECONDARY
                    && index.getVisibility() == IndexVisibility.SYNC) {
                indexes.add(index.getColumnNames());
            }
        }
        return CatalogTableAdapter.toCatalogTable(
                withIndex(table.getUnresolvedSchema(), new ArrayList<>(indexes)),
                table.getComment(),
                table.getPartitionKeys(),
                table.getOptions());
    }

    private static boolean isPrefixList(List<String> fullList, List<String> prefixList) {
        if (fullList.size() <= prefixList.size()) {
            return false;
        }

        for (int i = 0; i < prefixList.size(); i++) {
            if (!fullList.get(i).equals(prefixList.get(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Creates a virtual $changelog table by modifying the base table's to include metadata columns.
     */
    private CatalogBaseTable getVirtualChangelogTable(ObjectPath objectPath)
            throws TableNotExistException, CatalogException {
        // Extract the base table name (remove $changelog suffix)
        String virtualTableName = objectPath.getObjectName();
        String baseTableName =
                virtualTableName.substring(
                        0, virtualTableName.length() - CHANGELOG_TABLE_SUFFIX.length());

        // Get the base table
        ObjectPath baseObjectPath = new ObjectPath(objectPath.getDatabaseName(), baseTableName);
        TablePath baseTablePath = toTablePath(baseObjectPath);

        try {
            // Retrieve base table info
            TableInfo tableInfo = admin.getTableInfo(baseTablePath).get();

            // $changelog is supported for both PK tables and log tables:
            // - PK tables: have change types +I, -U, +U, -D
            // - Log tables: only have +A (append-only)

            // Convert to Flink table
            CatalogBaseTable catalogBaseTable = FlinkConversions.toFlinkTable(tableInfo);

            if (!(catalogBaseTable instanceof CatalogTable)) {
                throw new UnsupportedOperationException(
                        "Virtual $changelog tables are only supported for regular tables");
            }

            CatalogTable baseTable = (CatalogTable) catalogBaseTable;

            // Build the changelog schema by adding metadata columns
            Schema originalSchema = baseTable.getUnresolvedSchema();
            Schema changelogSchema = buildChangelogSchema(originalSchema);

            // Copy options from base table
            Map<String, String> newOptions = new HashMap<>(baseTable.getOptions());
            newOptions.put(BOOTSTRAP_SERVERS.key(), bootstrapServers);
            newOptions.putAll(securityConfigs);

            // Create a new CatalogTable with the modified schema
            return CatalogTableAdapter.toCatalogTable(
                    changelogSchema,
                    baseTable.getComment(),
                    baseTable.getPartitionKeys(),
                    newOptions);

        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (isTableNotExist(t)) {
                throw new TableNotExistException(getName(), baseObjectPath);
            } else {
                throw new CatalogException(
                        String.format(
                                "Failed to get virtual changelog table %s in %s",
                                objectPath, getName()),
                        t);
            }
        }
    }

    private Schema buildChangelogSchema(Schema originalSchema) {
        Schema.Builder builder = Schema.newBuilder();

        // Add metadata columns first
        builder.column("_change_type", STRING().notNull());
        builder.column("_log_offset", BIGINT().notNull());
        builder.column("_commit_timestamp", TIMESTAMP_LTZ(3).notNull());

        // Add all original columns (preserves all column attributes including comments)
        builder.fromColumns(originalSchema.getColumns());

        // Note: We don't copy primary keys or watermarks for virtual tables

        return builder.build();
    }

    /**
     * Creates a virtual $binlog table by modifying the base table's schema to include metadata
     * columns and nested before/after ROW fields.
     */
    private CatalogBaseTable getVirtualBinlogTable(ObjectPath objectPath)
            throws TableNotExistException, CatalogException {
        // Extract the base table name (remove $binlog suffix)
        String virtualTableName = objectPath.getObjectName();
        String baseTableName =
                virtualTableName.substring(
                        0, virtualTableName.length() - BINLOG_TABLE_SUFFIX.length());

        // Get the base table
        ObjectPath baseObjectPath = new ObjectPath(objectPath.getDatabaseName(), baseTableName);
        TablePath baseTablePath = toTablePath(baseObjectPath);

        try {
            // Retrieve base table info
            TableInfo tableInfo = admin.getTableInfo(baseTablePath).get();

            // $binlog is only supported for primary key tables
            if (!tableInfo.hasPrimaryKey()) {
                throw new UnsupportedOperationException(
                        String.format(
                                "$binlog virtual tables are only supported for primary key tables. "
                                        + "Table %s does not have a primary key.",
                                baseTablePath));
            }

            // Convert to Flink table
            CatalogBaseTable catalogBaseTable = FlinkConversions.toFlinkTable(tableInfo);

            if (!(catalogBaseTable instanceof CatalogTable)) {
                throw new UnsupportedOperationException(
                        "Virtual $binlog tables are only supported for regular tables");
            }

            CatalogTable baseTable = (CatalogTable) catalogBaseTable;

            // Build the binlog schema with nested before/after ROW columns
            Schema originalSchema = baseTable.getUnresolvedSchema();
            Schema binlogSchema = buildBinlogSchema(originalSchema);

            // Copy options from base table
            Map<String, String> newOptions = new HashMap<>(baseTable.getOptions());
            newOptions.put(BOOTSTRAP_SERVERS.key(), bootstrapServers);
            newOptions.putAll(securityConfigs);

            // Store whether the base table is partitioned for the table source to use.
            // Since binlog schema has nested columns, we can't use Flink's partition key mechanism.
            newOptions.put(
                    FlinkConnectorOptions.INTERNAL_BINLOG_IS_PARTITIONED.key(),
                    String.valueOf(!baseTable.getPartitionKeys().isEmpty()));

            // Create a new CatalogTable with the binlog schema
            // Binlog virtual tables don't have partition keys at the top level
            return CatalogTableAdapter.toCatalogTable(
                    binlogSchema, baseTable.getComment(), Collections.emptyList(), newOptions);

        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (t instanceof UnsupportedOperationException) {
                throw (UnsupportedOperationException) t;
            }
            if (isTableNotExist(t)) {
                throw new TableNotExistException(getName(), baseObjectPath);
            } else {
                throw new CatalogException(
                        String.format(
                                "Failed to get virtual binlog table %s in %s",
                                objectPath, getName()),
                        t);
            }
        }
    }

    private Schema buildBinlogSchema(Schema originalSchema) {
        Schema.Builder builder = Schema.newBuilder();

        // Add metadata columns
        builder.column("_change_type", STRING().notNull());
        builder.column("_log_offset", BIGINT().notNull());
        builder.column("_commit_timestamp", TIMESTAMP_LTZ(3).notNull());

        // Build nested ROW type from original columns for before/after fields
        // Using UnresolvedField since physCol.getDataType() returns AbstractDataType (unresolved)
        List<DataTypes.UnresolvedField> rowFields = new ArrayList<>();
        for (Schema.UnresolvedColumn col : originalSchema.getColumns()) {
            if (col instanceof Schema.UnresolvedPhysicalColumn) {
                Schema.UnresolvedPhysicalColumn physCol = (Schema.UnresolvedPhysicalColumn) col;
                rowFields.add(DataTypes.FIELD(physCol.getName(), physCol.getDataType()));
            }
        }
        AbstractDataType<?> nestedRowType =
                DataTypes.ROW(rowFields.toArray(new DataTypes.UnresolvedField[0]));

        // Add before and after as nullable nested ROW columns
        builder.column("before", nestedRowType);
        builder.column("after", nestedRowType);

        // Note: We don't copy primary keys or watermarks for virtual tables

        return builder.build();
    }

    private CatalogBaseTable getVirtualIndexTable(ObjectPath path, String suffix)
            throws TableNotExistException {
        try {
            TableInfo owner = admin.getTableInfo(toPhysicalTablePath(path)).get();
            Schema.Builder schema = Schema.newBuilder();
            if (suffix.equals(INDEXES_TABLE_SUFFIX)) {
                schema.column("index_name", STRING().notNull())
                        .column("index_type", STRING().notNull())
                        .column("columns", DataTypes.ARRAY(STRING().notNull()).notNull())
                        .column("visibility", STRING().notNull())
                        .column("bucket_count", INT().notNull())
                        .column("index_table_id", BIGINT().notNull());
            } else {
                String indexName = suffix.substring(INDEX_TABLE_SPLITTER.length());
                org.apache.fluss.metadata.Schema.Index declaration =
                        owner.getSchema().getIndexes().stream()
                                .filter(candidate -> indexName.equals(candidate.getIndexName()))
                                .findFirst()
                                .orElseThrow(() -> new TableNotExistException(getName(), path));
                IndexTableInfo info =
                        IndexTableInfo.derive(
                                owner,
                                declaration,
                                TableInfo.UNKNOWN_TABLE_ID,
                                1,
                                Collections.emptyMap(),
                                null);
                for (int field : IndexFlinkTableSource.dataProjection(owner, info)) {
                    schema.column(
                            info.getRowType().getFieldNames().get(field),
                            FlinkConversions.toFlinkType(info.getRowType().getTypeAt(field)));
                }
            }
            Map<String, String> options = new HashMap<>(securityConfigs);
            options.put(BOOTSTRAP_SERVERS.key(), bootstrapServers);
            return CatalogTableAdapter.toCatalogTable(
                    schema.build(), "Secondary index inspection", Collections.emptyList(), options);
        } catch (TableNotExistException e) {
            throw e;
        } catch (Exception e) {
            Throwable cause = ExceptionUtils.stripExecutionException(e);
            if (isTableNotExist(cause)) {
                throw new TableNotExistException(getName(), path);
            }
            throw new CatalogException("Failed to resolve " + path, cause);
        }
    }

    /** Creates a read-only virtual table exposing the current bucket metadata snapshot. */
    private CatalogBaseTable getVirtualBucketsTable(ObjectPath objectPath)
            throws TableNotExistException, CatalogException {
        String virtualTableName = objectPath.getObjectName();
        String baseTableName =
                virtualTableName.substring(
                        0, virtualTableName.length() - BUCKETS_TABLE_SUFFIX.length());
        ObjectPath baseObjectPath = new ObjectPath(objectPath.getDatabaseName(), baseTableName);

        try {
            // Validate that the base table exists. Bucket rows themselves are loaded by the source
            // when the query is translated into a bounded data stream.
            admin.getTableInfo(toTablePath(baseObjectPath)).get();

            Schema bucketsSchema =
                    Schema.newBuilder()
                            .column("table_path", STRING().notNull())
                            .column("table_id", BIGINT().notNull())
                            .column("partition_id", BIGINT())
                            .column("partition_name", STRING())
                            .column("bucket_id", INT().notNull())
                            .column("leader_id", INT())
                            .column("leader_epoch", INT())
                            .column("bucket_epoch", INT())
                            .column("replicas", DataTypes.ARRAY(INT().notNull()).notNull())
                            .column("isr", DataTypes.ARRAY(INT().notNull()).notNull())
                            .build();
            Map<String, String> options = new HashMap<>();
            options.put(BOOTSTRAP_SERVERS.key(), bootstrapServers);
            options.putAll(securityConfigs);
            return CatalogTableAdapter.toCatalogTable(
                    bucketsSchema,
                    "Current bucket placement and leader/ISR metadata",
                    Collections.emptyList(),
                    options);
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (isTableNotExist(t)) {
                throw new TableNotExistException(getName(), baseObjectPath);
            }
            throw new CatalogException(
                    String.format(
                            "Failed to get virtual buckets table %s in %s", objectPath, getName()),
                    t);
        }
    }
}
