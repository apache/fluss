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

package org.apache.fluss.flink.lake;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.utils.DataLakeUtils;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.utils.PropertiesUtils;

import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.FlinkCatalogFactory;
import org.apache.paimon.flink.FlinkFileIOLoader;
import org.apache.paimon.options.Options;

import javax.annotation.Nullable;

import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;

import static org.apache.fluss.metadata.DataLakeFormat.ICEBERG;
import static org.apache.fluss.metadata.DataLakeFormat.PAIMON;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A lake flink catalog to delegate the operations on lake table. */
public class LakeFlinkCatalog implements AutoCloseable {

    // Must match IcebergCatalogUtils in fluss-lake-iceberg, which the server and the tiering
    // service use: catalogs such as JdbcCatalog scope their tables by catalog name.
    private static final String ICEBERG_CATALOG_NAME_KEY = "name";
    private static final String ICEBERG_CATALOG_DEFAULT_NAME = "fluss-iceberg-catalog";

    private final String catalogName;
    private final ClassLoader classLoader;

    private volatile Catalog catalog;
    private volatile DataLakeFormat lakeFormat;

    public LakeFlinkCatalog(String catalogName, ClassLoader classLoader) {
        this.catalogName = catalogName;
        this.classLoader = classLoader;
    }

    public Catalog getLakeCatalog(
            Configuration tableOptions, Map<String, String> lakeCatalogProperties) {
        // TODO: Currently, a Fluss cluster only supports a single DataLake storage.
        // However, in the
        //  future, it may support multiple DataLakes. The following code assumes
        // that a single
        //  lakeCatalog is shared across multiple tables, which will no longer be
        // valid in such
        //  cases and should be updated accordingly.
        if (catalog == null) {
            synchronized (this) {
                if (catalog == null) {
                    DataLakeFormat lakeFormat =
                            tableOptions.get(ConfigOptions.TABLE_DATALAKE_FORMAT);
                    if (lakeFormat == null) {
                        throw new IllegalArgumentException(
                                "DataLake format is not specified in table options. "
                                        + "Please ensure '"
                                        + ConfigOptions.TABLE_DATALAKE_FORMAT.key()
                                        + "' is set.");
                    }
                    Map<String, String> catalogProperties =
                            new HashMap<>(DataLakeUtils.extractLakeCatalogProperties(tableOptions));
                    // properties in catalog are preferred
                    catalogProperties.putAll(
                            PropertiesUtils.extractAndRemovePrefix(
                                    lakeCatalogProperties, lakeFormat + "."));
                    if (lakeFormat == PAIMON) {
                        catalog =
                                PaimonCatalogFactory.create(
                                        catalogName, catalogProperties, classLoader);
                        this.lakeFormat = PAIMON;
                    } else if (lakeFormat == ICEBERG) {
                        catalog =
                                IcebergCatalogFactory.create(
                                        catalogProperties.getOrDefault(
                                                ICEBERG_CATALOG_NAME_KEY,
                                                ICEBERG_CATALOG_DEFAULT_NAME),
                                        catalogProperties);
                        this.lakeFormat = ICEBERG;
                    } else {
                        throw new UnsupportedOperationException(
                                "Unsupported data lake format: " + lakeFormat);
                    }
                }
            }
        }
        return catalog;
    }

    public DataLakeFormat getLakeFormat() {
        checkNotNull(
                lakeFormat,
                "DataLake format is null, must call getLakeCatalog first to initialize lake format.");
        return lakeFormat;
    }

    /** Resolves a table name using the target lake format's branch syntax. */
    public static String resolveTableName(
            @Nullable DataLakeFormat lakeFormat, String tableName, @Nullable String branch) {
        if (branch == null) {
            return tableName;
        }
        if (lakeFormat == PAIMON) {
            return tableName
                    + Identifier.SYSTEM_TABLE_SPLITTER
                    + Identifier.SYSTEM_BRANCH_PREFIX
                    + branch;
        }
        throw new UnsupportedOperationException(
                "Option '"
                        + ConfigOptions.TABLE_DATALAKE_BRANCH.key()
                        + "' is not supported for lake format: "
                        + lakeFormat);
    }

    @Override
    public void close() throws Exception {
        if (catalog != null) {
            catalog.close();
        }
    }

    /**
     * Factory for creating Paimon Catalog instances.
     *
     * <p>Purpose: Encapsulates Paimon-related dependencies (e.g. FlinkFileIOLoader) to avoid direct
     * dependency in the main LakeCatalog class.
     */
    public static class PaimonCatalogFactory {

        private PaimonCatalogFactory() {}

        public static Catalog create(
                String catalogName,
                Map<String, String> catalogProperties,
                ClassLoader classLoader) {
            return FlinkCatalogFactory.createCatalog(
                    catalogName,
                    CatalogContext.create(
                            Options.fromMap(catalogProperties), null, new FlinkFileIOLoader()),
                    classLoader);
        }
    }

    /** Factory use reflection to create Iceberg Catalog instances. */
    public static class IcebergCatalogFactory {

        private IcebergCatalogFactory() {}

        // Iceberg 1.4.3 is the last Java 8 compatible version, while the Flink 1.18+ connector
        // requires Iceberg 1.5.0+.
        // Using reflection to maintain Java 8 compatibility.
        // Once Fluss drops Java 8, we can remove the reflection code
        public static Catalog create(String catalogName, Map<String, String> catalogProperties) {
            // Map "type" to "catalog-type" (equivalent)
            // Required: either "catalog-type" (standard type) or "catalog-impl"
            // (fully-qualified custom class, mandatory if "catalog-type" is missing)
            if (catalogProperties.containsKey("type")) {
                catalogProperties.put("catalog-type", catalogProperties.get("type"));
            }
            try {
                Class<?> flinkCatalogFactoryClass =
                        Class.forName("org.apache.iceberg.flink.FlinkCatalogFactory");
                Object factoryInstance =
                        flinkCatalogFactoryClass.getDeclaredConstructor().newInstance();

                try {
                    Method createCatalogMethod =
                            flinkCatalogFactoryClass.getMethod(
                                    "createCatalog", String.class, Map.class);
                    return (Catalog)
                            createCatalogMethod.invoke(
                                    factoryInstance, catalogName, catalogProperties);
                } catch (NoSuchMethodException e) {
                    // Iceberg's Flink 2.x connectors only implement createCatalog(Context).
                    Method createCatalogMethod =
                            flinkCatalogFactoryClass.getMethod(
                                    "createCatalog", CatalogFactory.Context.class);
                    CatalogFactory.Context context =
                            new FactoryUtil.DefaultCatalogContext(
                                    catalogName,
                                    catalogProperties,
                                    new org.apache.flink.configuration.Configuration(),
                                    flinkCatalogFactoryClass.getClassLoader());
                    return (Catalog) createCatalogMethod.invoke(factoryInstance, context);
                }
            } catch (Exception e) {
                throw new RuntimeException(
                        "Failed to create Iceberg catalog using reflection. Please make sure iceberg-flink-runtime is on the classpath.",
                        e);
            }
        }
    }
}
