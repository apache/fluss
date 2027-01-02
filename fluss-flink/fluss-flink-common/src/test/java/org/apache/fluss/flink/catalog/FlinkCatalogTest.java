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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.IllegalConfigurationException;
import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.flink.adapter.CatalogMaterializedTableAdapter;
import org.apache.fluss.flink.adapter.SchemaAdapter;
import org.apache.fluss.flink.lake.LakeFlinkCatalog;
import org.apache.fluss.flink.sink.testutils.TestAdminAdapter;
import org.apache.fluss.flink.utils.FlinkConversions;
import org.apache.fluss.flink.utils.FlinkConversionsTest;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.testutils.common.MultiVersionTest;
import org.apache.fluss.utils.ExceptionUtils;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogDatabase;
import org.apache.flink.table.catalog.CatalogDatabaseImpl;
import org.apache.flink.table.catalog.CatalogMaterializedTable;
import org.apache.flink.table.catalog.CatalogPartitionImpl;
import org.apache.flink.table.catalog.CatalogPartitionSpec;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.GenericInMemoryCatalog;
import org.apache.flink.table.catalog.IntervalFreshness;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogMaterializedTable;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.TableChange;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.catalog.WatermarkSpec;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.DatabaseNotEmptyException;
import org.apache.flink.table.catalog.exceptions.DatabaseNotExistException;
import org.apache.flink.table.catalog.exceptions.FunctionNotExistException;
import org.apache.flink.table.catalog.exceptions.PartitionAlreadyExistsException;
import org.apache.flink.table.catalog.exceptions.PartitionSpecInvalidException;
import org.apache.flink.table.catalog.exceptions.TableAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.table.catalog.exceptions.TableNotPartitionedException;
import org.apache.flink.table.catalog.stats.CatalogColumnStatistics;
import org.apache.flink.table.catalog.stats.CatalogTableStatistics;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.utils.ResolvedExpressionMock;
import org.apache.flink.table.factories.Factory;
import org.apache.flink.table.factories.FactoryUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static java.util.Arrays.asList;
import static java.util.Collections.singletonList;
import static org.apache.fluss.config.ConfigOptions.BOOTSTRAP_SERVERS;
import static org.apache.fluss.config.ConfigOptions.TABLE_DATALAKE_DATABASE_NAME;
import static org.apache.fluss.config.ConfigOptions.TABLE_DATALAKE_ENABLED;
import static org.apache.fluss.config.ConfigOptions.TABLE_DATALAKE_FORMAT;
import static org.apache.fluss.config.ConfigOptions.TABLE_DATALAKE_TABLE_NAME;
import static org.apache.fluss.flink.FlinkConnectorOptions.BUCKET_KEY;
import static org.apache.fluss.flink.FlinkConnectorOptions.BUCKET_NUMBER;
import static org.apache.fluss.flink.FlinkConnectorOptions.SCAN_STARTUP_MODE;
import static org.apache.fluss.flink.adapter.CatalogTableAdapter.toCatalogTable;
import static org.apache.fluss.flink.utils.CatalogTableTestUtils.addOptions;
import static org.apache.fluss.flink.utils.CatalogTableTestUtils.checkEqualsIgnoreSchema;
import static org.apache.fluss.flink.utils.CatalogTableTestUtils.checkEqualsRespectSchema;
import static org.apache.fluss.metadata.DataLakeFormat.PAIMON;
import static org.apache.fluss.metadata.IndexType.SECONDARY;
import static org.apache.fluss.metadata.IndexVisibility.ASYNC;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.types.DataTypes.INT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link FlinkCatalog}. */
class FlinkCatalogTest {

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setClusterConf(initConfig())
                    .setNumOfTabletServers(1)
                    .build();

    private static final String CATALOG_NAME = "test-catalog";
    private static final String DEFAULT_DB = FlinkCatalogOptions.DEFAULT_DATABASE.defaultValue();

    private static final FlinkConversionsTest.TestRefreshHandler REFRESH_HANDLER =
            new FlinkConversionsTest.TestRefreshHandler("jobID: xxx, clusterId: yyy");

    private final TestTableNames tableNames = new TestTableNames();

    private Catalog catalog;
    private MockLakeFlinkCatalog mockLakeCatalog;
    private final ObjectPath tableInDefaultDb =
            new ObjectPath(DEFAULT_DB, tableNames.tableName("t1"));

    private static Configuration initConfig() {
        Configuration configuration = new Configuration();
        configuration.set(ConfigOptions.DATALAKE_FORMAT, PAIMON);
        return configuration;
    }

    protected ResolvedSchema createSchema() {
        return new ResolvedSchema(
                Arrays.asList(
                        Column.physical("first", DataTypes.STRING().notNull()),
                        Column.physical("second", DataTypes.INT()),
                        Column.physical("third", DataTypes.STRING().notNull())),
                Collections.emptyList(),
                UniqueConstraint.primaryKey("PK_first_third", Arrays.asList("first", "third")));
    }

    private CatalogTable newCatalogTable(Map<String, String> options) {
        ResolvedSchema resolvedSchema = this.createSchema();
        return newCatalogTable(resolvedSchema, options);
    }

    private CatalogTable newCatalogTable(
            ResolvedSchema resolvedSchema, Map<String, String> options) {
        CatalogTable origin =
                toCatalogTable(
                        Schema.newBuilder().fromResolvedSchema(resolvedSchema).build(),
                        "test comment",
                        Collections.emptyList(),
                        options);
        return new ResolvedCatalogTable(origin, resolvedSchema);
    }

    private CatalogMaterializedTable newCatalogMaterializedTable(
            ResolvedSchema resolvedSchema,
            CatalogMaterializedTable.RefreshMode refreshMode,
            Map<String, String> options) {
        CatalogMaterializedTable origin =
                CatalogMaterializedTableAdapter.newAdapter()
                        .schema(Schema.newBuilder().fromResolvedSchema(resolvedSchema).build())
                        .comment("test comment")
                        .options(options)
                        .partitionKeys(Collections.emptyList())
                        .definitionQuery("select first, second, third from t")
                        // TODO The configuration added in Flink 2.3 currently uses the same SQL.
                        .originalQuery("select first, second, third from t")
                        .expandedQuery("select first, second, third from t")
                        .freshness(IntervalFreshness.ofSecond("5"))
                        .logicalRefreshMode(
                                refreshMode == CatalogMaterializedTable.RefreshMode.CONTINUOUS
                                        ? CatalogMaterializedTable.LogicalRefreshMode.CONTINUOUS
                                        : CatalogMaterializedTable.LogicalRefreshMode.FULL)
                        .refreshMode(refreshMode)
                        .refreshStatus(CatalogMaterializedTable.RefreshStatus.INITIALIZING)
                        .build();
        return createResolvedCatalogMaterializedTable(
                origin, resolvedSchema, refreshMode, IntervalFreshness.ofSecond("5"));
    }

    protected ResolvedCatalogMaterializedTable createResolvedCatalogMaterializedTable(
            CatalogMaterializedTable origin,
            ResolvedSchema resolvedSchema,
            CatalogMaterializedTable.RefreshMode refreshMode,
            IntervalFreshness intervalFreshness) {
        return new ResolvedCatalogMaterializedTable(origin, resolvedSchema);
    }

    protected FlinkCatalog initCatalog(
            String catalogName,
            String databaseName,
            String bootstrapServers,
            LakeFlinkCatalog lakeFlinkCatalog) {
        return new FlinkCatalog(
                catalogName,
                databaseName,
                bootstrapServers,
                Thread.currentThread().getContextClassLoader(),
                Collections.emptyMap(),
                Collections::emptyMap,
                lakeFlinkCatalog);
    }

    @BeforeEach
    void beforeEach() throws Exception {
        // set fluss conf
        Configuration flussConf = FLUSS_CLUSTER_EXTENSION.getClientConfig();

        mockLakeCatalog =
                new MockLakeFlinkCatalog(
                        CATALOG_NAME, Thread.currentThread().getContextClassLoader());
        catalog =
                initCatalog(
                        CATALOG_NAME,
                        DEFAULT_DB,
                        String.join(",", flussConf.get(BOOTSTRAP_SERVERS)),
                        mockLakeCatalog);
        catalog.open();

        // Clean up any leftover tables from previous tests
        if (catalog.databaseExists(DEFAULT_DB)) {
            for (String table : catalog.listTables(DEFAULT_DB)) {
                catalog.dropTable(new ObjectPath(DEFAULT_DB, table), true);
            }
        } else {
            try {
                catalog.createDatabase(
                        DEFAULT_DB, new CatalogDatabaseImpl(Collections.emptyMap(), null), true);
            } catch (CatalogException e) {
                // the auto partitioned manager may create the db zk node
                // in another thread, so if exception is NodeExistsException, just ignore
                if (!ExceptionUtils.findThrowableWithMessage(
                                e, "KeeperException$NodeExistsException")
                        .isPresent()) {
                    throw e;
                }
            }
        }
    }

    @AfterEach
    void afterEach() {
        if (catalog != null) {
            catalog.close();
        }
    }

    static Stream<Arguments> secondaryIndexCases() {
        org.apache.fluss.metadata.Schema overlapping =
                intSchema("a", "b", "c")
                        .primaryKey("a", "b")
                        .index("by_pk", "a", "b")
                        .index("by_prefix", "a")
                        .index("by_c", "c")
                        .index("by_ba", "b", "a")
                        .build();
        org.apache.fluss.metadata.Schema partitioned =
                intSchema("a", "b", "c", "dt")
                        .primaryKey("a", "b", "dt")
                        .index("by_c", "c")
                        .index("by_prefix_dup", "a", "dt")
                        .build();
        List<List<String>> visibleIndexes = asList(asList("id"), asList("user_id", "region"));
        TableDescriptor.Builder composite =
                TableDescriptor.builder().schema(overlapping).distributedBy(1, "a");
        TableDescriptor.Builder byDate =
                TableDescriptor.builder().schema(partitioned).distributedBy(1, "a");
        return Stream.of(
                Arguments.of(secondaryIndexTable(false), visibleIndexes),
                Arguments.of(secondaryIndexTable(true), visibleIndexes),
                Arguments.of(
                        indexedTableInfo(composite),
                        asList(asList("a", "b"), asList("a"), asList("c"), asList("b", "a"))),
                Arguments.of(
                        indexedTableInfo(byDate.partitionedBy("dt")),
                        asList(asList("a", "b", "dt"), asList("a", "dt"), asList("c"))));
    }

    @ParameterizedTest
    @MethodSource("secondaryIndexCases")
    @MultiVersionTest
    void testSecondaryIndexVisibility(TableInfo info, List<List<String>> indexes) throws Exception {
        CatalogTable table = getIndexedTable(info);
        Schema expected = FlinkConversions.toFlinkTable(info).getUnresolvedSchema();
        if (SchemaAdapter.supportIndex()) {
            expected = SchemaAdapter.withIndex(expected, indexes);
        }
        assertThat(table.getUnresolvedSchema()).isEqualTo(expected);
    }

    @Test
    @MultiVersionTest
    void testSecondaryIndexOptions() throws Exception {
        CatalogTable table = getIndexedTable(secondaryIndexTable(true));
        assertThat(table.getOptions())
                .containsEntry("lookup.allow-async-index", "true")
                .containsEntry("secondary-index.by_user.columns", "user_id,region")
                .containsEntry("secondary-index.by_user.visibility", "sync")
                .containsEntry("secondary-index.by_user_copy.columns", "user_id,region")
                .containsEntry("secondary-index.by_user_copy.visibility", "sync")
                .containsEntry("secondary-index.by_region.columns", "region")
                .containsEntry("secondary-index.by_region.visibility", "async");
    }

    private static TableInfo secondaryIndexTable(boolean allowAsyncIndex) {
        org.apache.fluss.metadata.Schema schema =
                intSchema("id", "user_id", "region")
                        .primaryKey("id")
                        .index("by_user", "user_id", "region")
                        .index("by_user_copy", "user_id", "region")
                        .index("by_region", SECONDARY, singletonList("region"), ASYNC, null)
                        .build();
        TableDescriptor.Builder builder =
                TableDescriptor.builder().schema(schema).distributedBy(1, "id");
        if (allowAsyncIndex) {
            builder.customProperty("lookup.allow-async-index", "true");
        }
        return indexedTableInfo(builder);
    }

    private static org.apache.fluss.metadata.Schema.Builder intSchema(String... cols) {
        org.apache.fluss.metadata.Schema.Builder schema =
                org.apache.fluss.metadata.Schema.newBuilder();
        for (String col : cols) {
            schema.column(col, INT());
        }
        return schema;
    }

    private static TableInfo indexedTableInfo(TableDescriptor.Builder builder) {
        TablePath path = TablePath.of(DEFAULT_DB, "orders");
        return TableInfo.of(path, 1L, 1, builder.build(), DEFAULT_REMOTE_DATA_DIR, 1L, 1L);
    }

    static CatalogTable getIndexedTable(TableInfo info) throws TableNotExistException {
        FlinkCatalog flinkCatalog =
                new FlinkCatalog(
                        CATALOG_NAME,
                        DEFAULT_DB,
                        "localhost:9123",
                        Thread.currentThread().getContextClassLoader(),
                        Collections.emptyMap(),
                        Collections::emptyMap);
        flinkCatalog.admin =
                new TestAdminAdapter() {
                    @Override
                    public CompletableFuture<TableInfo> getTableInfo(TablePath tablePath) {
                        return CompletableFuture.completedFuture(info);
                    }
                };
        return (CatalogTable) flinkCatalog.getTable(new ObjectPath(DEFAULT_DB, "orders"));
    }

    @Test
    @MultiVersionTest
    void testCreateTable() throws Exception {
        Map<String, String> options = new HashMap<>();
        assertThatThrownBy(() -> catalog.getTable(tableInDefaultDb))
                .isInstanceOf(TableNotExistException.class)
                .hasMessage(
                        String.format(
                                "Table (or view) %s does not exist in Catalog %s.",
                                tableInDefaultDb, CATALOG_NAME));
        CatalogTable table = this.newCatalogTable(options);
        catalog.createTable(this.tableInDefaultDb, table, false);
        assertThat(catalog.tableExists(this.tableInDefaultDb)).isTrue();
        // test invalid table
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        new ObjectPath(DEFAULT_DB, "**invalid"), table, false))
                .isInstanceOf(InvalidTableException.class)
                .hasMessage(
                        "Table name **invalid is invalid: '**invalid' contains one or more characters other than ASCII alphanumerics, '_' and '-'");
        // create the table again, should throw exception with ignore if exist = false
        assertThatThrownBy(() -> catalog.createTable(this.tableInDefaultDb, table, false))
                .isInstanceOf(TableAlreadyExistException.class)
                .hasMessage(
                        String.format(
                                "Table (or view) %s already exists in Catalog %s.",
                                this.tableInDefaultDb, CATALOG_NAME));
        // should be ok since we set ignore if exist = true
        catalog.createTable(this.tableInDefaultDb, table, true);
        // get the table and check
        CatalogBaseTable tableCreated = catalog.getTable(this.tableInDefaultDb);

        // put bucket key option
        Map<String, String> addedOptions = new HashMap<>();
        addedOptions.put(BUCKET_KEY.key(), "first,third");
        addedOptions.put(BUCKET_NUMBER.key(), "1");
        CatalogTable expectedTable = addOptions(table, addedOptions);
        checkEqualsRespectSchema((CatalogTable) tableCreated, expectedTable);
        assertThat(tableCreated.getDescription().get()).isEqualTo("test comment");

        // list tables
        List<String> tables = catalog.listTables(DEFAULT_DB);
        assertThat(tables.size()).isEqualTo(1L);
        assertThat(tables.get(0)).isEqualTo(this.tableInDefaultDb.getObjectName());
        catalog.dropTable(this.tableInDefaultDb, false);
        assertThat(catalog.listTables(DEFAULT_DB)).isEmpty();
        // drop the table again, should throw exception with ignoreIfNotExists = false
        assertThatThrownBy(() -> catalog.dropTable(this.tableInDefaultDb, false))
                .isInstanceOf(TableNotExistException.class)
                .hasMessage(
                        String.format(
                                "Table (or view) %s does not exist in Catalog %s.",
                                this.tableInDefaultDb, CATALOG_NAME));
        // should be ok since we set ignoreIfNotExists = true
        catalog.dropTable(this.tableInDefaultDb, true);
        // create table from a non-exist db
        ObjectPath nonExistDbPath = ObjectPath.fromString("non.exist");

        // remove bucket-key
        table.getOptions().remove("bucket-key");
        assertThatThrownBy(() -> catalog.createTable(nonExistDbPath, table, false))
                .isInstanceOf(DatabaseNotExistException.class)
                .hasMessage(
                        "Database %s does not exist in Catalog %s.",
                        nonExistDbPath.getDatabaseName(), CATALOG_NAME);

        // test create partition table
        options.put(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED.key(), "true");
        options.put(ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT.key(), "day");
        ResolvedSchema resolvedSchema = this.createSchema();
        CatalogTable table2 =
                new ResolvedCatalogTable(
                        toCatalogTable(
                                Schema.newBuilder().fromResolvedSchema(resolvedSchema).build(),
                                "test comment",
                                Collections.singletonList("first"),
                                options),
                        resolvedSchema);
        catalog.createTable(this.tableInDefaultDb, table2, false);
        tableCreated = catalog.getTable(this.tableInDefaultDb);
        // need to overwrite the option
        addedOptions.put(BUCKET_KEY.key(), "third");

        expectedTable = addOptions(table2, addedOptions);

        checkEqualsRespectSchema((CatalogTable) tableCreated, expectedTable);

        assertThatThrownBy(() -> catalog.renameTable(this.tableInDefaultDb, "newName", false))
                .isInstanceOf(UnsupportedOperationException.class);

        // Test lake table handling - should throw TableNotExistException for non-existent lake
        // table
        ObjectPath lakePath = new ObjectPath(DEFAULT_DB, "regularTable$lake");
        assertThatThrownBy(() -> catalog.getTable(lakePath))
                .isInstanceOf(TableNotExistException.class)
                .hasMessageContaining("regularTable$lake does not exist");
    }

    @Test
    void testCreateAlreadyExistsLakeTable() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(TABLE_DATALAKE_ENABLED.key(), "true");
        options.put(TABLE_DATALAKE_FORMAT.key(), PAIMON.name());

        ObjectPath lakeTablePath = new ObjectPath(DEFAULT_DB, "lake_table");
        CatalogTable table = this.newCatalogTable(options);
        catalog.createTable(lakeTablePath, table, false);
        assertThat(catalog.tableExists(lakeTablePath)).isTrue();
        // get the lake table from lake catalog.
        mockLakeCatalog.registerLakeTable(lakeTablePath, table);
        assertThat((CatalogTable) catalog.getTable(new ObjectPath(DEFAULT_DB, "lake_table$lake")))
                .isEqualTo(table);

        // drop fluss table
        catalog.dropTable(lakeTablePath, false);
        assertThat(catalog.tableExists(lakeTablePath)).isFalse();
        // create the table again should be ok, because the existing lake table is matched
        catalog.createTable(lakeTablePath, table, false);
    }

    @Test
    void testStreamTablePreservesSchemaAndOptions() throws Exception {
        for (boolean lakeEnabled : Arrays.asList(false, true)) {
            ObjectPath basePath = new ObjectPath(DEFAULT_DB, "stream_base_" + lakeEnabled);
            ObjectPath streamPath =
                    new ObjectPath(DEFAULT_DB, basePath.getObjectName() + "$stream");
            Map<String, String> options = new HashMap<>();
            options.put(TABLE_DATALAKE_ENABLED.key(), String.valueOf(lakeEnabled));
            options.put(TABLE_DATALAKE_FORMAT.key(), PAIMON.name());
            catalog.createTable(basePath, newCatalogTable(options), false);

            CatalogTable baseTable = (CatalogTable) catalog.getTable(basePath);
            CatalogTable streamTable = (CatalogTable) catalog.getTable(streamPath);
            assertThat(streamTable.getUnresolvedSchema())
                    .isEqualTo(baseTable.getUnresolvedSchema());
            assertThat(streamTable.getPartitionKeys()).isEqualTo(baseTable.getPartitionKeys());
            assertThat(streamTable.getComment()).isEqualTo(baseTable.getComment());
            assertThat(streamTable.getOptions()).isEqualTo(baseTable.getOptions());
            assertThat(catalog.tableExists(streamPath)).isTrue();
        }
        ObjectPath missingPath = new ObjectPath(DEFAULT_DB, "missing$stream");
        assertThat(catalog.tableExists(missingPath)).isFalse();
        assertThatThrownBy(() -> catalog.getTable(missingPath))
                .isInstanceOf(TableNotExistException.class);
    }

    @Test
    void testGetLakeTableWithCustomLakePath() throws Exception {
        String flussTableName = "fluss_table";
        TablePath lakeTablePath = TablePath.of("custom_lake_db", "custom_lake_table");

        Map<String, String> options = new HashMap<>();
        options.put(TABLE_DATALAKE_ENABLED.key(), "true");
        options.put(TABLE_DATALAKE_FORMAT.key(), PAIMON.name());
        options.put(TABLE_DATALAKE_DATABASE_NAME.key(), lakeTablePath.getDatabaseName());
        options.put(TABLE_DATALAKE_TABLE_NAME.key(), lakeTablePath.getTableName());

        ObjectPath flussTablePath = new ObjectPath(DEFAULT_DB, flussTableName);
        catalog.createTable(flussTablePath, newCatalogTable(options), false);

        CatalogTable lakeTable = newCatalogTable(Collections.emptyMap());
        mockLakeCatalog.catalog.createDatabase(
                lakeTablePath.getDatabaseName(),
                new CatalogDatabaseImpl(Collections.emptyMap(), null),
                true);
        mockLakeCatalog.registerLakeTable(
                new ObjectPath(lakeTablePath.getDatabaseName(), lakeTablePath.getTableName()),
                lakeTable);
        CatalogBaseTable gottenLakeTable =
                catalog.getTable(new ObjectPath(DEFAULT_DB, flussTableName + "$lake"));
        assertThat(gottenLakeTable.getOptions())
                .containsAllEntriesOf(lakeTable.getOptions())
                .containsEntry(
                        FlinkCatalog.LAKE_TABLE_DATABASE_NAME_OPTION,
                        lakeTablePath.getDatabaseName())
                .containsEntry(FlinkCatalog.LAKE_TABLE_NAME_OPTION, lakeTablePath.getTableName());

        CatalogTable snapshotsTable = newCatalogTable(Collections.emptyMap());
        mockLakeCatalog.registerLakeTable(
                new ObjectPath(
                        lakeTablePath.getDatabaseName(),
                        lakeTablePath.getTableName() + "$snapshots"),
                snapshotsTable);
        CatalogBaseTable gottenSnapshotsTable =
                catalog.getTable(new ObjectPath(DEFAULT_DB, flussTableName + "$lake$snapshots"));
        assertThat(gottenSnapshotsTable.getOptions())
                .containsAllEntriesOf(snapshotsTable.getOptions())
                .containsEntry(
                        FlinkCatalog.LAKE_TABLE_DATABASE_NAME_OPTION,
                        lakeTablePath.getDatabaseName())
                .containsEntry(FlinkCatalog.LAKE_TABLE_NAME_OPTION, lakeTablePath.getTableName());
    }

    @Test
    void testCreateTableWithBucket() throws Exception {
        // for pk table;
        // set bucket count and bucket key;
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET_NUMBER.key(), "10");
        options.put(BUCKET_KEY.key(), "first,third");

        createAndCheckAndDropTable(createSchema(), tableInDefaultDb, options);

        // for non pk table
        // set nothing;
        ResolvedSchema schema =
                ResolvedSchema.of(Column.physical("first", DataTypes.STRING().notNull()));
        options = new HashMap<>();
        // default is 1
        options.put(BUCKET_NUMBER.key(), "1");
        createAndCheckAndDropTable(schema, tableInDefaultDb, options);

        // set bucket count;
        options.put(BUCKET_NUMBER.key(), "10");
        createAndCheckAndDropTable(schema, tableInDefaultDb, options);

        // set bucket count and bucket key;
        options.put("bucket-key", "first");
        createAndCheckAndDropTable(schema, tableInDefaultDb, options);

        // only set bucket key
        createAndCheckAndDropTable(schema, tableInDefaultDb, options);
    }

    @Test
    void testCreateTableWithWatermarkAndComputedCol() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("k1", "v1");
        options.put(BUCKET_NUMBER.key(), "10");
        ResolvedExpression waterMark =
                new ResolvedExpressionMock(DataTypes.TIMESTAMP(9), () -> "second");
        ResolvedExpressionMock colExpr =
                new ResolvedExpressionMock(DataTypes.STRING().notNull(), () -> "first");
        ResolvedSchema resolvedSchema =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical("first", DataTypes.STRING().notNull()),
                                Column.physical("second", DataTypes.TIMESTAMP()),
                                Column.computed("third", colExpr)),
                        Collections.singletonList(WatermarkSpec.of("second", waterMark)),
                        UniqueConstraint.primaryKey(
                                "PK_first", Collections.singletonList("first")));
        CatalogTable origin =
                toCatalogTable(
                        Schema.newBuilder().fromResolvedSchema(resolvedSchema).build(),
                        "test comment",
                        Collections.emptyList(),
                        new HashMap<>(options));
        CatalogTable originResolvedTable = new ResolvedCatalogTable(origin, resolvedSchema);
        ObjectPath path = new ObjectPath(DEFAULT_DB, "t2");
        catalog.createTable(path, originResolvedTable, false);
        CatalogTable tableCreated = (CatalogTable) catalog.getTable(path);
        // resolve it and check
        TestSchemaResolver resolver = new TestSchemaResolver();
        resolver.addExpression("second", waterMark);
        resolver.addExpression("first", colExpr);
        // check the resolved schema
        assertThat(resolver.resolve(tableCreated.getUnresolvedSchema())).isEqualTo(resolvedSchema);
        // copy the origin options
        originResolvedTable = originResolvedTable.copy(options);

        // not need to check schema now
        // put bucket key option
        CatalogTable expectedTable =
                addOptions(
                        originResolvedTable, Collections.singletonMap(BUCKET_KEY.key(), "first"));
        checkEqualsIgnoreSchema(tableCreated, expectedTable);
        catalog.dropTable(path, false);
    }

    @Test
    void testUnsupportedTable() {
        // test create non fluss table
        Map<String, String> options = new HashMap<>();
        options.put(FactoryUtil.CONNECTOR.key(), "kafka");
        final CatalogTable table = this.newCatalogTable(options);
        assertThatThrownBy(() -> catalog.createTable(this.tableInDefaultDb, table, false))
                .isInstanceOf(CatalogException.class)
                .hasMessageContaining("Fluss Catalog only supports fluss tables");
        options = new HashMap<>();
        // test create with meta column
        Column metaDataCol = Column.metadata("second", DataTypes.INT(), "k1", true);
        ResolvedSchema resolvedSchema =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical("first", DataTypes.STRING().notNull()),
                                metaDataCol),
                        Collections.emptyList(),
                        UniqueConstraint.primaryKey(
                                "PK_first", Collections.singletonList("first")));
        CatalogTable table1 = this.newCatalogTable(resolvedSchema, options);
        assertThatThrownBy(() -> catalog.createTable(this.tableInDefaultDb, table1, false))
                .isInstanceOf(CatalogException.class)
                .hasMessage("Metadata column %s is not supported.", metaDataCol);
    }

    @Test
    void testCreateAndDropMaterializedTable() throws Exception {
        ObjectPath mt1 = new ObjectPath(DEFAULT_DB, tableNames.tableName("mt1"));
        CatalogMaterializedTable materializedTable =
                newCatalogMaterializedTable(
                        this.createSchema(),
                        CatalogMaterializedTable.RefreshMode.CONTINUOUS,
                        Collections.emptyMap());
        catalog.createTable(mt1, materializedTable, false);

        assertThat(catalog.tableExists(mt1)).isTrue();
        // create the table again, should throw exception with ignore if exist = false
        assertThatThrownBy(() -> catalog.createTable(mt1, materializedTable, false))
                .isInstanceOf(TableAlreadyExistException.class)
                .hasMessage(
                        String.format(
                                "Table (or view) %s already exists in Catalog %s.",
                                mt1, CATALOG_NAME));

        // should be ok since we set ignore if exist = true
        catalog.createTable(mt1, materializedTable, true);
        // get the table and check
        CatalogBaseTable tableCreated = catalog.getTable(mt1);

        // put bucket key option
        Map<String, String> addedOptions = new HashMap<>();
        addedOptions.put(BUCKET_KEY.key(), "first,third");
        addedOptions.put(BUCKET_NUMBER.key(), "1");
        CatalogMaterializedTable expectedTable = addOptions(materializedTable, addedOptions);
        checkEqualsRespectSchema(tableCreated, expectedTable);
        assertThat(tableCreated.getDescription().get()).isEqualTo("test comment");

        // list tables
        List<String> tables = catalog.listTables(DEFAULT_DB);
        assertThat(tables.size()).isEqualTo(1L);
        assertThat(tables.get(0)).isEqualTo(mt1.getObjectName());
        catalog.dropTable(mt1, false);
        assertThat(catalog.listTables(DEFAULT_DB)).isEmpty();

        // drop the table again, should throw exception with ignoreIfNotExists = false
        assertThatThrownBy(() -> catalog.dropTable(mt1, false))
                .isInstanceOf(TableNotExistException.class)
                .hasMessage(
                        String.format(
                                "Table (or view) %s does not exist in Catalog %s.",
                                mt1, CATALOG_NAME));
        // should be ok since we set ignoreIfNotExists = true
        catalog.dropTable(mt1, true);

        // create table from a non-exist db
        ObjectPath nonExistDbPath = ObjectPath.fromString("non.exist");

        // remove bucket-key
        materializedTable.getOptions().remove("bucket-key");
        assertThatThrownBy(() -> catalog.createTable(nonExistDbPath, materializedTable, false))
                .isInstanceOf(DatabaseNotExistException.class)
                .hasMessage(
                        "Database %s does not exist in Catalog %s.",
                        nonExistDbPath.getDatabaseName(), CATALOG_NAME);
    }

    @Test
    @MultiVersionTest
    void testListMaterializedTables() throws Exception {
        FlinkCatalog flinkCatalog = (FlinkCatalog) catalog;
        assertThat(flinkCatalog.listMaterializedTables(DEFAULT_DB)).isEmpty();

        catalog.createTable(tableInDefaultDb, newCatalogTable(Collections.emptyMap()), false);
        CatalogMaterializedTable materializedTable =
                newCatalogMaterializedTable(
                        this.createSchema(),
                        CatalogMaterializedTable.RefreshMode.CONTINUOUS,
                        Collections.emptyMap());
        catalog.createTable(
                new ObjectPath(DEFAULT_DB, tableNames.tableName("mt1")), materializedTable, false);
        catalog.createTable(
                new ObjectPath(DEFAULT_DB, tableNames.tableName("mt2")), materializedTable, false);

        assertThat(flinkCatalog.listMaterializedTables(DEFAULT_DB))
                .containsExactlyInAnyOrder(
                        tableNames.tableName("mt1"), tableNames.tableName("mt2"));
        assertThat(catalog.listTables(DEFAULT_DB))
                .containsExactlyInAnyOrder(
                        tableInDefaultDb.getObjectName(),
                        tableNames.tableName("mt1"),
                        tableNames.tableName("mt2"));

        assertThatThrownBy(() -> flinkCatalog.listMaterializedTables("non_exist_db"))
                .isInstanceOf(DatabaseNotExistException.class)
                .hasMessage(
                        "Database %s does not exist in Catalog %s.", "non_exist_db", CATALOG_NAME);
    }

    @Test
    void testAlterMaterializedTable() throws Exception {
        ObjectPath mt2 = new ObjectPath(DEFAULT_DB, tableNames.tableName("mt2"));
        CatalogMaterializedTable materializedTable =
                newCatalogMaterializedTable(
                        this.createSchema(),
                        CatalogMaterializedTable.RefreshMode.CONTINUOUS,
                        Collections.emptyMap());
        catalog.createTable(mt2, materializedTable, false);

        assertThat(catalog.tableExists(mt2)).isTrue();

        // alter materialized table refresh status and handler
        // put bucket key option
        Map<String, String> addedOptions = new HashMap<>();
        addedOptions.put(BUCKET_KEY.key(), "first,third");
        addedOptions.put(BUCKET_NUMBER.key(), "1");
        CatalogMaterializedTable expectedMaterializedTable =
                materializedTable
                        .copy(
                                CatalogMaterializedTable.RefreshStatus.ACTIVATED,
                                REFRESH_HANDLER.asSummaryString(),
                                REFRESH_HANDLER.toBytes())
                        .copy(addedOptions);

        List<TableChange> tableChanges = new ArrayList<>();
        tableChanges.add(
                new TableChange.ModifyRefreshStatus(
                        CatalogMaterializedTable.RefreshStatus.ACTIVATED));
        tableChanges.add(
                new TableChange.ModifyRefreshHandler(
                        REFRESH_HANDLER.asSummaryString(), REFRESH_HANDLER.toBytes()));
        catalog.alterTable(mt2, expectedMaterializedTable, tableChanges, false);

        CatalogBaseTable updatedTable = catalog.getTable(mt2);
        checkEqualsRespectSchema(updatedTable, expectedMaterializedTable);

        catalog.dropTable(mt2, false);
    }

    @Test
    void testCreateUnsupportedMaterializedTable() {
        CatalogMaterializedTable materializedTable =
                newCatalogMaterializedTable(
                        this.createSchema(),
                        CatalogMaterializedTable.RefreshMode.FULL,
                        Collections.emptyMap());
        // Fluss doesn't support insert overwrite in batch mode now, so full refresh mode is not
        // supported now.
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        new ObjectPath(DEFAULT_DB, "mt"), materializedTable, false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "Fluss currently supports only continuous refresh mode for materialized tables.");
    }

    @Test
    void testDatabase() throws Exception {
        // test create db1
        catalog.createDatabase("db1", new CatalogDatabaseImpl(Collections.emptyMap(), null), false);
        // test create db2
        catalog.createDatabase(
                "db2",
                new CatalogDatabaseImpl(
                        Collections.singletonMap(SCAN_STARTUP_MODE.key(), "earliest"),
                        "test comment"),
                false);
        assertThat(catalog.databaseExists("db2")).isTrue();
        CatalogDatabase db2 = catalog.getDatabase("db2");
        assertThat(db2.getComment()).isEqualTo("test comment");
        assertThat(db2.getProperties())
                .isEqualTo(Collections.singletonMap(SCAN_STARTUP_MODE.key(), "earliest"));
        // test DatabaseNotExistException when get db
        String notExistDb = "db3";
        assertThatThrownBy(() -> catalog.getDatabase(notExistDb))
                .isInstanceOf(DatabaseNotExistException.class)
                .hasMessage("Database %s does not exist in Catalog %s.", notExistDb, CATALOG_NAME);

        // create the database again should throw exception with ignore if exist = false
        assertThatThrownBy(
                () ->
                        catalog.createDatabase(
                                "db2",
                                new CatalogDatabaseImpl(Collections.emptyMap(), "test comment"),
                                false));
        // should be ok since we set ignore if exist = true
        catalog.createDatabase(
                "db2", new CatalogDatabaseImpl(Collections.emptyMap(), "test comment2"), true);
        db2 = catalog.getDatabase("db2");
        assertThat(db2.getComment()).isEqualTo("test comment");
        assertThat(db2.getProperties())
                .isEqualTo(Collections.singletonMap(SCAN_STARTUP_MODE.key(), "earliest"));
        // test create table in db1
        ObjectPath path1 = new ObjectPath("db1", "t1");
        CatalogTable table = this.newCatalogTable(new HashMap<>());
        catalog.createTable(path1, table, false);
        CatalogBaseTable tableCreated = catalog.getTable(path1);

        // put bucket key and bucket number option
        Map<String, String> addedOptions = new HashMap<>();
        addedOptions.put(BUCKET_KEY.key(), "first,third");
        addedOptions.put(BUCKET_NUMBER.key(), "1");
        CatalogTable expectedTable = addOptions(table, addedOptions);
        checkEqualsRespectSchema((CatalogTable) tableCreated, expectedTable);
        assertThat(catalog.listTables("db1")).isEqualTo(Collections.singletonList("t1"));
        assertThat(catalog.listDatabases()).isEqualTo(Arrays.asList("db1", "db2", DEFAULT_DB));
        // test drop db1;
        // should throw exception since db1 is not empty and we set cascade = false
        assertThatThrownBy(() -> catalog.dropDatabase("db1", false, false))
                .isInstanceOf(DatabaseNotEmptyException.class)
                .hasMessage("Database %s in catalog %s is not empty.", "db1", CATALOG_NAME);
        // should be ok since we set cascade = true
        catalog.dropDatabase("db1", false, true);
        // drop it again, should throw exception since db1 is not exist and we set ignoreIfNotExists
        // = false
        assertThatThrownBy(() -> catalog.dropDatabase("db1", false, true))
                .isInstanceOf(DatabaseNotExistException.class)
                .hasMessage("Database %s does not exist in Catalog %s.", "db1", CATALOG_NAME);
        // should be ok since we set ignoreIfNotExists = true
        catalog.dropDatabase("db1", true, true);
        // test list db
        assertThat(catalog.listDatabases()).isEqualTo(Arrays.asList("db2", DEFAULT_DB));
        catalog.dropDatabase("db2", false, true);
        // should be empty
        assertThat(catalog.listDatabases()).isEqualTo(Collections.singletonList(DEFAULT_DB));
        // should throw exception since the db is not exist and we set ignoreIfNotExists = false
        assertThatThrownBy(() -> catalog.listTables("unknown"))
                .isInstanceOf(DatabaseNotExistException.class)
                .hasMessage("Database %s does not exist in Catalog %s.", "unknown", CATALOG_NAME);
        assertThatThrownBy(() -> catalog.alterDatabase("db2", null, false))
                .isInstanceOf(DatabaseNotExistException.class);
        assertThat(catalog.getDefaultDatabase()).isEqualTo(DEFAULT_DB);
    }

    @Test
    void testAlterDatabase() throws Exception {
        // Create database with initial properties
        String dbName = "test_alter_db";
        Map<String, String> initialProps = new HashMap<>();
        initialProps.put("key1", "value1");
        initialProps.put("key2", "value2");

        catalog.createDatabase(dbName, new CatalogDatabaseImpl(initialProps, null), false);

        // Verify initial state
        CatalogDatabase currentDb = catalog.getDatabase(dbName);
        assertThat(currentDb.getProperties()).containsEntry("key1", "value1");
        assertThat(currentDb.getProperties()).containsEntry("key2", "value2");
        assertThat(currentDb.getComment()).isNull();

        // Alter database: add new property and update existing property
        Map<String, String> newProps1 = new HashMap<>(currentDb.getProperties());
        newProps1.put("key3", "value3");
        newProps1.put("key1", "updated_value1");

        CatalogDatabase newDb1 = new CatalogDatabaseImpl(newProps1, null);
        catalog.alterDatabase(dbName, newDb1, false);

        // Verify first alteration
        CatalogDatabase alteredDb1 = catalog.getDatabase(dbName);
        assertThat(alteredDb1.getProperties()).containsEntry("key1", "updated_value1");
        assertThat(alteredDb1.getProperties()).containsEntry("key2", "value2");
        assertThat(alteredDb1.getProperties()).containsEntry("key3", "value3");
        assertThat(alteredDb1.getComment()).isNull();

        // Alter database: add comment
        Map<String, String> newProps2 = new HashMap<>(alteredDb1.getProperties());
        CatalogDatabase newDb2 = new CatalogDatabaseImpl(newProps2, "test comment");
        catalog.alterDatabase(dbName, newDb2, false);

        // Verify comment change
        CatalogDatabase alteredDb2 = catalog.getDatabase(dbName);
        assertThat(alteredDb2.getProperties()).containsEntry("key1", "updated_value1");
        assertThat(alteredDb2.getProperties()).containsEntry("key2", "value2");
        assertThat(alteredDb2.getProperties()).containsEntry("key3", "value3");
        assertThat(alteredDb2.getComment()).isEqualTo("test comment");

        // Alter database: reset a property (remove key2)
        Map<String, String> newProps3 = new HashMap<>();
        newProps3.put("key1", "updated_value1");
        newProps3.put("key3", "value3");

        CatalogDatabase newDb3 = new CatalogDatabaseImpl(newProps3, "test comment");
        catalog.alterDatabase(dbName, newDb3, false);

        // Verify reset
        CatalogDatabase alteredDb3 = catalog.getDatabase(dbName);
        assertThat(alteredDb3.getProperties()).containsEntry("key1", "updated_value1");
        assertThat(alteredDb3.getProperties()).containsEntry("key3", "value3");
        assertThat(alteredDb3.getProperties()).doesNotContainKey("key2");
        assertThat(alteredDb3.getComment()).isEqualTo("test comment");

        // Test database not exist
        assertThatThrownBy(() -> catalog.alterDatabase("non_exist_db", newDb3, false))
                .isInstanceOf(DatabaseNotExistException.class)
                .hasMessage(
                        "Database %s does not exist in Catalog %s.", "non_exist_db", CATALOG_NAME);

        // Test with ignoreIfNotExists = true
        catalog.alterDatabase("non_exist_db", newDb3, true);

        // Clean up
        catalog.dropDatabase(dbName, false, true);
    }

    @Test
    void testCatalogWithNullDefaultDatabase() throws Exception {
        // Test catalog with null default database
        Configuration flussConf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
        assertThatThrownBy(
                        () ->
                                new FlinkCatalog(
                                        "test-catalog-no-default",
                                        null, // null default database
                                        String.join(
                                                ",",
                                                flussConf.get(ConfigOptions.BOOTSTRAP_SERVERS)),
                                        Thread.currentThread().getContextClassLoader(),
                                        Collections.emptyMap(),
                                        Collections::emptyMap))
                .hasMessageContaining("defaultDatabase cannot be null or empty");
    }

    @Test
    void testOperatePartitions() throws Exception {
        catalog.createDatabase("db1", new CatalogDatabaseImpl(Collections.emptyMap(), null), false);
        assertThatThrownBy(() -> catalog.listPartitions(new ObjectPath("db1", "unknown_table")))
                .isInstanceOf(TableNotExistException.class)
                .hasMessage(
                        "Table (or view) db1.unknown_table does not exist in Catalog test-catalog.");

        // create a none partitioned table.
        CatalogTable table = this.newCatalogTable(Collections.emptyMap());
        ObjectPath path1 = new ObjectPath(DEFAULT_DB, tableNames.tableName("t1"));
        catalog.createTable(path1, table, false);
        assertThatThrownBy(() -> catalog.listPartitions(path1))
                .isInstanceOf(TableNotPartitionedException.class)
                .hasMessage(
                        "Table %s in catalog test-catalog is not partitioned.",
                        path1.getFullName());

        // create partition table and list partitions.
        ObjectPath path2 = new ObjectPath(DEFAULT_DB, "partitioned_t1");
        ResolvedSchema resolvedSchema = this.createSchema();
        CatalogTable table2 =
                new ResolvedCatalogTable(
                        toCatalogTable(
                                Schema.newBuilder().fromResolvedSchema(resolvedSchema).build(),
                                "test comment",
                                Collections.singletonList("first"),
                                Collections.emptyMap()),
                        resolvedSchema);
        catalog.createTable(path2, table2, false);
        catalog.createPartition(
                path2,
                new CatalogPartitionSpec(Collections.singletonMap("first", "1")),
                null,
                false);

        List<CatalogPartitionSpec> catalogPartitionSpecs = catalog.listPartitions(path2);
        assertThat(catalogPartitionSpecs).hasSize(1);
        assertThat(catalogPartitionSpecs.get(0).getPartitionSpec()).containsEntry("first", "1");

        CatalogPartitionSpec testSpec =
                new CatalogPartitionSpec(Collections.singletonMap("first", "1"));
        List<CatalogPartitionSpec> catalogPartitionSpecs1 = catalog.listPartitions(path2, testSpec);
        assertThat(catalogPartitionSpecs1).hasSize(1);
        assertThat(catalogPartitionSpecs1.get(0).getPartitionSpec()).containsEntry("first", "1");

        // test list partition by partitionSpec
        CatalogPartitionSpec invalidTestSpec =
                new CatalogPartitionSpec(Collections.singletonMap("second", ""));
        assertThatThrownBy(() -> catalog.listPartitions(path2, invalidTestSpec))
                .isInstanceOf(PartitionSpecInvalidException.class)
                .hasMessageContaining(
                        "PartitionSpec CatalogPartitionSpec{{second=}} does not match");

        // NEW: Test dropPartition functionality
        CatalogPartitionSpec firstPartSpec = catalogPartitionSpecs.get(0);
        catalog.dropPartition(path2, firstPartSpec, false);

        // Verify partition is gone
        assertThat(catalog.listPartitions(path2)).isEmpty();

        // Recreate partition for further testing
        catalog.createPartition(path2, firstPartSpec, null, false);

        // Test dropping non-existent partition
        CatalogPartitionSpec nonExistentSpec =
                new CatalogPartitionSpec(Collections.singletonMap("first", "999"));
        assertThatThrownBy(() -> catalog.dropPartition(path2, nonExistentSpec, false))
                .isInstanceOf(
                        org.apache.flink.table.catalog.exceptions.PartitionNotExistException.class)
                .hasMessage(
                        "Partition CatalogPartitionSpec{{first=999}} of table fluss.partitioned_t1 in catalog test-catalog does not exist.");

        // Should not throw with ignoreIfNotExists = true
        catalog.dropPartition(path2, nonExistentSpec, true);

        // NEW: Test unsupported partition operations
        assertThatThrownBy(() -> catalog.getPartition(path2, firstPartSpec))
                .isInstanceOf(UnsupportedOperationException.class);

        assertThatThrownBy(() -> catalog.partitionExists(path2, firstPartSpec))
                .isInstanceOf(UnsupportedOperationException.class);

        assertThatThrownBy(() -> catalog.alterPartition(path2, firstPartSpec, null, false))
                .isInstanceOf(UnsupportedOperationException.class);

        assertThatThrownBy(() -> catalog.listPartitionsByFilter(path2, Collections.emptyList()))
                .isInstanceOf(UnsupportedOperationException.class);

        // Clean up the partition we created for testing
        catalog.dropPartition(path2, firstPartSpec, false);
    }

    @Test
    void testVirtualTablePartitionsAndExistence() throws Exception {
        // Create a partitioned PK table
        ObjectPath basePath = new ObjectPath(DEFAULT_DB, "partitioned_virtual_t");
        ResolvedSchema resolvedSchema = this.createSchema();
        CatalogTable partitionedTable =
                new ResolvedCatalogTable(
                        toCatalogTable(
                                Schema.newBuilder().fromResolvedSchema(resolvedSchema).build(),
                                "test comment",
                                Collections.singletonList("first"),
                                Collections.emptyMap()),
                        resolvedSchema);
        catalog.createTable(basePath, partitionedTable, false);

        // Create a partition on the base table
        CatalogPartitionSpec partSpec =
                new CatalogPartitionSpec(Collections.singletonMap("first", "1"));
        catalog.createPartition(basePath, partSpec, null, false);

        // Verify base table partitions
        List<CatalogPartitionSpec> basePartitions = catalog.listPartitions(basePath);
        assertThat(basePartitions).hasSize(1);
        assertThat(basePartitions.get(0).getPartitionSpec()).containsEntry("first", "1");

        ObjectPath streamPath = new ObjectPath(DEFAULT_DB, "partitioned_virtual_t$stream");
        assertThat(catalog.tableExists(streamPath)).isTrue();
        assertThat(catalog.listPartitions(streamPath)).isEqualTo(basePartitions);
        assertThat(catalog.listPartitions(streamPath, partSpec)).isEqualTo(basePartitions);

        // Test tableExists on $changelog virtual table — should return true (base table exists)
        ObjectPath changelogPath =
                new ObjectPath(
                        DEFAULT_DB, "partitioned_virtual_t" + FlinkCatalog.CHANGELOG_TABLE_SUFFIX);
        assertThat(catalog.tableExists(changelogPath)).isTrue();

        // Test listPartitions on $changelog virtual table — should return same partitions as base
        List<CatalogPartitionSpec> changelogPartitions = catalog.listPartitions(changelogPath);
        assertThat(changelogPartitions).hasSize(1);
        assertThat(changelogPartitions.get(0).getPartitionSpec()).containsEntry("first", "1");

        // Test listPartitions with spec on $changelog virtual table
        List<CatalogPartitionSpec> changelogPartitionsWithSpec =
                catalog.listPartitions(changelogPath, partSpec);
        assertThat(changelogPartitionsWithSpec).hasSize(1);
        assertThat(changelogPartitionsWithSpec.get(0).getPartitionSpec())
                .containsEntry("first", "1");

        // Test tableExists on $binlog virtual table — should return true (base table exists)
        ObjectPath binlogPath =
                new ObjectPath(
                        DEFAULT_DB, "partitioned_virtual_t" + FlinkCatalog.BINLOG_TABLE_SUFFIX);
        assertThat(catalog.tableExists(binlogPath)).isTrue();

        // Test listPartitions on $binlog virtual table — should return same partitions as base
        List<CatalogPartitionSpec> binlogPartitions = catalog.listPartitions(binlogPath);
        assertThat(binlogPartitions).hasSize(1);
        assertThat(binlogPartitions.get(0).getPartitionSpec()).containsEntry("first", "1");

        // Test createPartition on $changelog virtual table — should be rejected (read-only)
        CatalogPartitionSpec partSpec2 =
                new CatalogPartitionSpec(Collections.singletonMap("first", "2"));
        assertThatThrownBy(() -> catalog.createPartition(changelogPath, partSpec2, null, false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("read-only virtual table");
        assertThat(catalog.listPartitions(basePath)).hasSize(1);

        // Test dropPartition on $binlog virtual table — should be rejected (read-only)
        assertThatThrownBy(() -> catalog.dropPartition(binlogPath, partSpec, false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("read-only virtual table");
        assertThat(catalog.listPartitions(basePath)).hasSize(1);

        // Clean up
        catalog.dropPartition(basePath, partSpec, false);
        catalog.dropTable(basePath, false);
    }

    @Test
    void testCreatePartitionProperties() {
        CatalogPartitionSpec spec = new CatalogPartitionSpec(Collections.singletonMap("pt", "p1"));
        Map<String, String> options = new HashMap<>();
        options.put("buckets.num", "2");
        assertThatThrownBy(
                        () ->
                                catalog.createPartition(
                                        tableInDefaultDb,
                                        spec,
                                        new CatalogPartitionImpl(options, null),
                                        true))
                .isInstanceOf(CatalogException.class)
                .hasMessageContaining("buckets.num");

        options.put(BUCKET_NUMBER.key(), "4");
        options.put(BUCKET_KEY.key(), "id");
        assertThatThrownBy(
                        () ->
                                catalog.createPartition(
                                        tableInDefaultDb,
                                        spec,
                                        new CatalogPartitionImpl(options, null),
                                        true))
                .isInstanceOf(CatalogException.class)
                .hasMessageContaining("buckets.num")
                .hasMessageContaining("bucket.key");
    }

    @Test
    void testCreatePartitions() throws Exception {
        ObjectPath nonPartitionedPath = new ObjectPath(DEFAULT_DB, "non_partitioned_table1");
        ResolvedSchema resolvedSchema = this.createSchema();
        // test TableNotExistException
        assertThatThrownBy(
                        () ->
                                catalog.createPartition(
                                        nonPartitionedPath,
                                        new CatalogPartitionSpec(
                                                Collections.singletonMap("first", "1")),
                                        null,
                                        false))
                .isInstanceOf(TableNotExistException.class)
                .hasMessage(
                        "Table (or view) %s does not exist in Catalog %s.",
                        nonPartitionedPath, CATALOG_NAME);

        // create non-partition table
        CatalogTable nonPartitionedTable = this.newCatalogTable(Collections.emptyMap());
        catalog.createTable(nonPartitionedPath, nonPartitionedTable, false);

        // test TableNotPartitionedException
        assertThatThrownBy(
                        () ->
                                catalog.createPartition(
                                        nonPartitionedPath,
                                        new CatalogPartitionSpec(
                                                Collections.singletonMap("first", "1")),
                                        null,
                                        false))
                .isInstanceOf(TableNotPartitionedException.class)
                .hasMessage(
                        "Table %s in catalog %s is not partitioned.",
                        nonPartitionedPath, CATALOG_NAME);

        // create partition table
        ObjectPath partitionedPath = new ObjectPath(DEFAULT_DB, "partitioned_table1");
        CatalogTable partitionedTable =
                new ResolvedCatalogTable(
                        toCatalogTable(
                                Schema.newBuilder().fromResolvedSchema(resolvedSchema).build(),
                                "test comment",
                                Collections.singletonList("first"),
                                Collections.emptyMap()),
                        resolvedSchema);
        catalog.createTable(partitionedPath, partitionedTable, false);

        // test InvalidPartitionException
        assertThatThrownBy(
                        () ->
                                catalog.createPartition(
                                        partitionedPath,
                                        new CatalogPartitionSpec(
                                                Collections.singletonMap("first", "**")),
                                        null,
                                        false))
                .rootCause()
                .isInstanceOf(InvalidPartitionException.class)
                .hasMessage(
                        "The partition value ** is invalid: '**' contains one or more characters other than ASCII alphanumerics, '_' and '-'");

        // create partition success
        catalog.createPartition(
                partitionedPath,
                new CatalogPartitionSpec(Collections.singletonMap("first", "success")),
                null,
                false);

        // test PartitionAlreadyExistsException
        assertThatThrownBy(
                        () ->
                                catalog.createPartition(
                                        partitionedPath,
                                        new CatalogPartitionSpec(
                                                Collections.singletonMap("first", "success")),
                                        new CatalogPartitionImpl(Collections.emptyMap(), null),
                                        false))
                .isInstanceOf(PartitionAlreadyExistsException.class)
                .hasMessage(
                        "Partition CatalogPartitionSpec{{%s}} of table %s in catalog %s already exists.",
                        "first=success", partitionedPath, CATALOG_NAME);
    }

    @Test
    void testConnectionFailureHandling() {
        // Create a catalog with invalid connection settings
        Catalog badCatalog =
                new FlinkCatalog(
                        "bad-catalog",
                        "default",
                        "invalid-bootstrap-server:9092",
                        Thread.currentThread().getContextClassLoader(),
                        Collections.emptyMap(),
                        Collections::emptyMap);

        // Test open() throws proper exception
        assertThatThrownBy(badCatalog::open)
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("No resolvable bootstrap urls");
    }

    @Test
    void testStatisticsOperations() throws Exception {
        //  Statistics testing
        CatalogTable table = newCatalogTable(Collections.emptyMap());
        ObjectPath tablePath = new ObjectPath(DEFAULT_DB, "statsTable");
        catalog.createTable(tablePath, table, false);

        // Test table statistics - should return UNKNOWN for existing tables
        CatalogTableStatistics tableStats = catalog.getTableStatistics(tablePath);
        assertThat(tableStats).isEqualTo(CatalogTableStatistics.UNKNOWN);

        CatalogColumnStatistics columnStats = catalog.getTableColumnStatistics(tablePath);
        assertThat(columnStats).isEqualTo(CatalogColumnStatistics.UNKNOWN);

        // Test that statistics methods return UNKNOWN even for non-existent tables
        ObjectPath nonExistent = new ObjectPath(DEFAULT_DB, "nonexistent");
        CatalogTableStatistics nonExistentStats = catalog.getTableStatistics(nonExistent);
        assertThat(nonExistentStats).isEqualTo(CatalogTableStatistics.UNKNOWN);

        CatalogColumnStatistics nonExistentColStats = catalog.getTableColumnStatistics(nonExistent);
        assertThat(nonExistentColStats).isEqualTo(CatalogColumnStatistics.UNKNOWN);

        // Create partitioned table for partition statistics testing
        ResolvedSchema schema = createSchema();
        CatalogTable partTable =
                new ResolvedCatalogTable(
                        toCatalogTable(
                                Schema.newBuilder().fromResolvedSchema(schema).build(),
                                "partitioned table for stats",
                                Collections.singletonList("first"),
                                Collections.emptyMap()),
                        schema);

        ObjectPath partTablePath = new ObjectPath(DEFAULT_DB, "partStatsTable");
        catalog.createTable(partTablePath, partTable, false);

        CatalogPartitionSpec partSpec =
                new CatalogPartitionSpec(Collections.singletonMap("first", "value"));
        catalog.createPartition(partTablePath, partSpec, null, false);

        // Test partition statistics - should return UNKNOWN
        CatalogTableStatistics partStats = catalog.getPartitionStatistics(partTablePath, partSpec);
        assertThat(partStats).isEqualTo(CatalogTableStatistics.UNKNOWN);

        CatalogColumnStatistics partColStats =
                catalog.getPartitionColumnStatistics(partTablePath, partSpec);
        assertThat(partColStats).isEqualTo(CatalogColumnStatistics.UNKNOWN);

        // Test unsupported statistics operations
        assertThatThrownBy(() -> catalog.alterTableStatistics(tablePath, null, false))
                .isInstanceOf(UnsupportedOperationException.class);

        assertThatThrownBy(() -> catalog.alterTableColumnStatistics(tablePath, null, false))
                .isInstanceOf(UnsupportedOperationException.class);

        assertThatThrownBy(
                        () ->
                                catalog.alterPartitionStatistics(
                                        partTablePath, partSpec, null, false))
                .isInstanceOf(UnsupportedOperationException.class);

        assertThatThrownBy(
                        () ->
                                catalog.alterPartitionColumnStatistics(
                                        partTablePath, partSpec, null, false))
                .isInstanceOf(UnsupportedOperationException.class);

        // Clean up
        catalog.dropPartition(partTablePath, partSpec, false);
        catalog.dropTable(partTablePath, false);
        catalog.dropTable(tablePath, false);
    }

    @Test
    void testViewsAndFunctions() throws Exception {

        List<String> views = catalog.listViews(DEFAULT_DB);
        assertThat(views).isEmpty();

        // Test functions operations
        List<String> functions = catalog.listFunctions(DEFAULT_DB);
        assertThat(functions)
                .contains(
                        "rb_build_agg",
                        "rb_or_agg",
                        "rb_and_agg",
                        "rb_xor_agg",
                        "rb_cardinality",
                        "rb_build",
                        "rb_contains",
                        "rb_to_array",
                        "rb_or",
                        "rb_and",
                        "rb_xor",
                        "rb_andnot");

        ObjectPath functionPath = new ObjectPath(DEFAULT_DB, "testFunction");
        assertThat(catalog.functionExists(functionPath)).isFalse();

        // Test getFunction - should always throw FunctionNotExistException
        assertThatThrownBy(() -> catalog.getFunction(functionPath))
                .isInstanceOf(FunctionNotExistException.class);

        // Test unsupported function operations
        assertThatThrownBy(() -> catalog.createFunction(functionPath, null, false))
                .isInstanceOf(UnsupportedOperationException.class);

        assertThatThrownBy(() -> catalog.alterFunction(functionPath, null, false))
                .isInstanceOf(UnsupportedOperationException.class);

        assertThatThrownBy(() -> catalog.dropFunction(functionPath, false))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void testGetFactory() {
        Optional<Factory> factory = catalog.getFactory();
        assertThat(factory).isPresent();
        assertThat(factory.get()).isInstanceOf(FlinkTableFactory.class);
    }

    @Test
    void testSecurityConfigsIntegration() throws Exception {
        Map<String, String> securityConfigs = new HashMap<>();
        securityConfigs.put("security.protocol", "SASL_SSL");
        securityConfigs.put("sasl.mechanism", "PLAIN");

        // Create catalog with security configs
        Configuration flussConf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
        Catalog securedCatalog =
                new FlinkCatalog(
                        "secured-catalog",
                        DEFAULT_DB,
                        String.join(",", flussConf.get(BOOTSTRAP_SERVERS)),
                        Thread.currentThread().getContextClassLoader(),
                        securityConfigs,
                        Collections::emptyMap);
        securedCatalog.open();

        try {
            securedCatalog.createDatabase(
                    DEFAULT_DB, new CatalogDatabaseImpl(Collections.emptyMap(), null), true);

            Map<String, String> tableOptions = new HashMap<>();
            CatalogTable table = newCatalogTable(tableOptions);
            securedCatalog.createTable(tableInDefaultDb, table, false);

            // Get table and verify security configs are included
            CatalogBaseTable retrievedTable = securedCatalog.getTable(tableInDefaultDb);
            Map<String, String> actualOptions = retrievedTable.getOptions();

            assertThat(actualOptions).containsEntry("security.protocol", "SASL_SSL");
            assertThat(actualOptions).containsEntry("sasl.mechanism", "PLAIN");
            assertThat(actualOptions).containsKey(BOOTSTRAP_SERVERS.key());

        } finally {
            securedCatalog.close();
        }
    }

    private void createAndCheckAndDropTable(
            final ResolvedSchema schema, ObjectPath tablePath, Map<String, String> options)
            throws Exception {
        CatalogTable table = newCatalogTable(schema, options);
        catalog.createTable(tablePath, table, false);
        CatalogBaseTable tableCreated = catalog.getTable(tablePath);
        checkEqualsRespectSchema((CatalogTable) tableCreated, table);
        catalog.dropTable(tablePath, false);
    }

    private static class MockLakeFlinkCatalog extends LakeFlinkCatalog {
        private final GenericInMemoryCatalog catalog;

        public MockLakeFlinkCatalog(String catalogName, ClassLoader classLoader) {
            super(catalogName, classLoader);
            catalog = new GenericInMemoryCatalog(catalogName, DEFAULT_DB);
        }

        @Override
        public Catalog getLakeCatalog(
                Configuration tableOptions, Map<String, String> lakeCatalogProperties) {
            return catalog;
        }

        void registerLakeTable(ObjectPath tablePath, CatalogTable table)
                throws TableAlreadyExistException, DatabaseNotExistException {
            catalog.createTable(tablePath, table, false);
        }
    }

    @Test
    void testBitmapFunctionsRegistered() throws Exception {
        List<String> functions = catalog.listFunctions(DEFAULT_DB);

        // aggregate functions
        assertThat(functions).contains("rb_build_agg", "rb_or_agg", "rb_and_agg", "rb_xor_agg");
        // scalar functions
        assertThat(functions)
                .contains(
                        "rb_cardinality",
                        "rb_build",
                        "rb_contains",
                        "rb_to_array",
                        "rb_or",
                        "rb_and",
                        "rb_xor",
                        "rb_andnot");

        // verify each function exists and resolves to the correct class
        assertThat(catalog.functionExists(new ObjectPath(DEFAULT_DB, "rb_cardinality"))).isTrue();
        assertThat(catalog.functionExists(new ObjectPath(DEFAULT_DB, "rb_build"))).isTrue();
        assertThat(catalog.functionExists(new ObjectPath(DEFAULT_DB, "rb_contains"))).isTrue();
        assertThat(catalog.functionExists(new ObjectPath(DEFAULT_DB, "rb_to_array"))).isTrue();
        assertThat(catalog.functionExists(new ObjectPath(DEFAULT_DB, "rb_or"))).isTrue();
        assertThat(catalog.functionExists(new ObjectPath(DEFAULT_DB, "rb_and"))).isTrue();
        assertThat(catalog.functionExists(new ObjectPath(DEFAULT_DB, "rb_xor_agg"))).isTrue();
        assertThat(catalog.functionExists(new ObjectPath(DEFAULT_DB, "rb_xor"))).isTrue();
        assertThat(catalog.functionExists(new ObjectPath(DEFAULT_DB, "rb_andnot"))).isTrue();

        // verify unknown still returns false
        assertThat(catalog.functionExists(new ObjectPath(DEFAULT_DB, "unknown_fn"))).isFalse();
    }

    @Test
    void testBuiltinFunctionsRequireExistingDatabase() throws Exception {
        String nonexistentDb = "nonexistent_db_for_functions";
        assertThat(catalog.databaseExists(nonexistentDb)).isFalse();

        // listFunctions on a nonexistent database throws
        assertThatThrownBy(() -> catalog.listFunctions(nonexistentDb))
                .isInstanceOf(DatabaseNotExistException.class)
                .hasMessage(
                        "Database %s does not exist in Catalog %s.", nonexistentDb, CATALOG_NAME);

        // functionExists on a nonexistent database returns false, not throw
        ObjectPath qualifiedInNonexistentDb = new ObjectPath(nonexistentDb, "rb_build");
        assertThat(catalog.functionExists(qualifiedInNonexistentDb)).isFalse();

        // getFunction on a nonexistent database throws FunctionNotExistException
        assertThatThrownBy(() -> catalog.getFunction(qualifiedInNonexistentDb))
                .isInstanceOf(FunctionNotExistException.class);

        // built-in functions still resolve from every existing database, not just DEFAULT_DB
        String secondDb = "second_db_for_functions";
        catalog.createDatabase(
                secondDb, new CatalogDatabaseImpl(Collections.emptyMap(), null), true);
        try {
            assertThat(catalog.functionExists(new ObjectPath(secondDb, "rb_build"))).isTrue();
            assertThat(catalog.getFunction(new ObjectPath(secondDb, "rb_build"))).isNotNull();
            assertThat(catalog.listFunctions(secondDb))
                    .contains("rb_build_agg", "rb_or_agg", "rb_and_agg", "rb_xor_agg");
        } finally {
            catalog.dropDatabase(secondDb, true, true);
        }
    }
}
