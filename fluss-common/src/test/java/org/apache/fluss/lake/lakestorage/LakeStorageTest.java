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

package org.apache.fluss.lake.lakestorage;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.lake.lakestorage.LakeTableLookuperManager.LookupCacheOptions;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.TestingLakeSource;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.plugin.PluginManager;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;

/** Tests for the {@link LakeStorage} base class. */
class LakeStorageTest {
    private static final String TEST_LAKE_PLUGIN_FORMAT = "test-plugin";
    private static final TableDescriptor TEST_TABLE_DESCRIPTOR =
            TableDescriptor.builder()
                    .schema(Schema.newBuilder().column("id", DataTypes.BIGINT()).build())
                    .build();

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCreateLakeSourceWithoutBranch(boolean wrapPlugin) {
        TestPaimonLakeStorage inner = new TestPaimonLakeStorage();
        LakeStorage storage = wrapPlugin ? wrapLakeStorage(inner) : inner;
        TablePath tablePath = TablePath.of("lake_db", "events");

        assertThat(storage.createLakeSource(tablePath)).isSameAs(inner.lakeSource);
        assertThat(inner.sourceTablePath).isEqualTo(tablePath);
        inner.sourceTablePath = null;

        assertThat(storage.createLakeSource(tablePath, new TableConfig(new Configuration())))
                .isSameAs(inner.lakeSource);
        assertThat(inner.sourceTablePath).isEqualTo(tablePath);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCreateLakeSourceRejectsUnsupportedBranch(boolean wrapPlugin) {
        TestPaimonLakeStorage inner = new TestPaimonLakeStorage();
        LakeStorage storage = wrapPlugin ? wrapLakeStorage(inner) : inner;
        Configuration configuration = new Configuration();
        configuration.set(ConfigOptions.TABLE_DATALAKE_BRANCH, "rt");

        assertThatThrownBy(
                        () ->
                                storage.createLakeSource(
                                        TablePath.of("lake_db", "events"),
                                        new TableConfig(configuration)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Reading a specific branch is not supported for this lake storage.");
        assertThat(inner.sourceTablePath).isNull();
    }

    @Test
    void testWrappedLakeStorageForwardsBranchConfiguration() {
        TablePath tablePath = TablePath.of("lake_db", "events");
        Configuration configuration = new Configuration();
        configuration.set(ConfigOptions.TABLE_DATALAKE_BRANCH, "rt");
        TableConfig tableConfig = new TableConfig(configuration);
        LakeSource<?> branchSource = new TestingLakeSource();
        LakeStorage storage =
                wrapLakeStorage(
                        new TestPaimonLakeStorage() {
                            @Override
                            public LakeSource<?> createLakeSource(
                                    TablePath path, TableConfig config) {
                                assertThat(path).isEqualTo(tablePath);
                                assertThat(config).isSameAs(tableConfig);
                                return branchSource;
                            }
                        });

        assertThat(storage.createLakeSource(tablePath, tableConfig)).isSameAs(branchSource);
    }

    @Test
    void testLookupCacheOptionsRejectInvalidResourceLimits() {
        assertThatThrownBy(() -> new LookupCacheOptions(0L, Duration.ofHours(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LookupCacheOptions(1024L, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LookupCacheOptions(1024L, Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LookupCacheOptions(1024L, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void testContextWithoutCurrentLakeTablePath() {
        assertThat(new TestingLakeCatalogContext().getCurrentLakeTablePath()).isNull();
    }

    @Test
    void testInvalidPlugin() throws Exception {
        final Map<Class<?>, Iterator<?>> lakeStoragePlugins = new HashMap<>();
        lakeStoragePlugins.put(
                LakeStoragePlugin.class,
                Collections.singletonList(new LakeStorageTest.TestPluginLakeStoragePlugin())
                        .iterator());

        assertThatThrownBy(
                        () ->
                                LakeStoragePluginSetUp.fromDataLakeFormat(
                                        TEST_LAKE_PLUGIN_FORMAT + "1",
                                        new TestingPluginManager(lakeStoragePlugins)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("No LakeStoragePlugin can be found for datalake format: test-plugin1");
    }

    @Test
    void testWithPluginManager() throws Exception {
        final Map<Class<?>, Iterator<?>> lakeStoragePlugins = new HashMap<>();

        lakeStoragePlugins.put(
                LakeStoragePlugin.class,
                Collections.singletonList(new LakeStorageTest.TestPluginLakeStoragePlugin())
                        .iterator());

        LakeStoragePlugin lakeStoragePlugin =
                LakeStoragePluginSetUp.fromDataLakeFormat(
                        TEST_LAKE_PLUGIN_FORMAT, new TestingPluginManager(lakeStoragePlugins));

        assertThat(lakeStoragePlugin).isInstanceOf(PluginLakeStorageWrapper.class);
        LakeStorage lakeStorage = lakeStoragePlugin.createLakeStorage(new Configuration());

        // the LakeStorage should wrap TestPaimonLakeStorage
        assertThat(lakeStorage)
                .isInstanceOf(PluginLakeStorageWrapper.ClassLoaderFixingLakeStorage.class);
        assertThat(
                        ((PluginLakeStorageWrapper.ClassLoaderFixingLakeStorage) lakeStorage)
                                .getWrappedDelegate())
                .isInstanceOf(TestPaimonLakeStorage.class);
        assertThat(lakeStorage.createLakeTieringFactory().supportsPartitionMarkDone()).isFalse();

        // the LakeCatalog should wrap TestPaimonLakeCatalog
        LakeCatalog lakeCatalog = lakeStorage.createLakeCatalog();
        assertThat(lakeCatalog)
                .isInstanceOf(PluginLakeStorageWrapper.ClassLoaderFixingLakeCatalog.class);
        assertThat(
                        ((PluginLakeStorageWrapper.ClassLoaderFixingLakeCatalog) lakeCatalog)
                                .getWrappedDelegate())
                .isInstanceOf(TestPaimonLakeCatalog.class);

        assertThat(lakeCatalog.getTableDescriptor(TablePath.of("test_db", "test_table")))
                .isEqualTo(TEST_TABLE_DESCRIPTOR);
        assertThat(lakeCatalog.getLatestSnapshotId(TablePath.of("test_db", "test_table")))
                .contains(42L);

        LakeTableLookuperManager lookuperManager =
                lakeStorage.createLakeTableLookuperManager(
                        "lookup-dir", new LookupCacheOptions(1024L, Duration.ofHours(3)));
        assertThat(lookuperManager)
                .isInstanceOf(
                        PluginLakeStorageWrapper.ClassLoaderFixingLakeTableLookuperManager.class);
        TestLakeTableLookuperManager innerLookuperManager =
                (TestLakeTableLookuperManager)
                        ((PluginLakeStorageWrapper.ClassLoaderFixingLakeTableLookuperManager)
                                        lookuperManager)
                                .getWrappedDelegate();
        LookupCacheOptions updatedOptions = new LookupCacheOptions(2048L, Duration.ofMinutes(30));
        lookuperManager.reconfigure(updatedOptions);
        assertThat(innerLookuperManager.options).isSameAs(updatedOptions);
        assertThat(lookuperManager.fileCacheCapacityEvictions()).isEqualTo(3L);
        lookuperManager.close();
        assertThat(innerLookuperManager.closed).isTrue();
    }

    private static LakeStorage wrapLakeStorage(LakeStorage storage) {
        return PluginLakeStorageWrapper.of(
                        new TestPluginLakeStoragePlugin() {
                            @Override
                            public LakeStorage createLakeStorage(Configuration configuration) {
                                return storage;
                            }
                        })
                .createLakeStorage(new Configuration());
    }

    private static class TestingPluginManager implements PluginManager {

        private final Map<Class<?>, Iterator<?>> plugins;

        private TestingPluginManager(Map<Class<?>, Iterator<?>> plugins) {
            this.plugins = plugins;
        }

        @SuppressWarnings("unchecked")
        @Override
        public <P> Iterator<P> load(Class<P> service) {
            return (Iterator<P>) plugins.get(service);
        }
    }

    private static class TestPluginLakeStoragePlugin implements LakeStoragePlugin {

        private static final String IDENTIFIER = TEST_LAKE_PLUGIN_FORMAT;

        @Override
        public String identifier() {
            return IDENTIFIER;
        }

        @Override
        public LakeStorage createLakeStorage(Configuration configuration) {
            return new TestPaimonLakeStorage();
        }
    }

    private static class TestPaimonLakeStorage implements LakeStorage {
        private final LakeSource<?> lakeSource = new TestingLakeSource();
        private TablePath sourceTablePath;

        public TestPaimonLakeStorage() {}

        @Override
        public LakeTieringFactory<?, ?> createLakeTieringFactory() {
            return mock(LakeTieringFactory.class, CALLS_REAL_METHODS);
        }

        @Override
        public TestPaimonLakeCatalog createLakeCatalog() {
            return new TestPaimonLakeCatalog();
        }

        @Override
        public LakeSource<?> createLakeSource(TablePath tablePath) {
            sourceTablePath = tablePath;
            return lakeSource;
        }

        @Override
        public LakeTableLookuperManager createLakeTableLookuperManager(
                String ioTmpDir, LookupCacheOptions options) {
            return new TestLakeTableLookuperManager();
        }
    }

    private static class TestLakeTableLookuperManager implements LakeTableLookuperManager {

        private boolean closed;
        private LookupCacheOptions options;

        @Override
        public LakeTableLookuper createLakeTableLookuper(TablePath tablePath, Context context) {
            throw new UnsupportedOperationException("Not implemented");
        }

        @Override
        public void reconfigure(LookupCacheOptions options) {
            this.options = options;
        }

        @Override
        public long fileCacheCapacityEvictions() {
            return 3L;
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static class TestPaimonLakeCatalog implements LakeCatalog {

        @Override
        public TableDescriptor getTableDescriptor(TablePath tablePath) {
            return TEST_TABLE_DESCRIPTOR;
        }

        @Override
        public Optional<Long> getLatestSnapshotId(TablePath tablePath) {
            return Optional.of(42L);
        }

        @Override
        public void createTable(
                TablePath tablePath, TableDescriptor tableDescriptor, Context context)
                throws TableAlreadyExistException {}

        @Override
        public void alterTable(TablePath tablePath, List<TableChange> tableChanges, Context context)
                throws TableNotExistException {}
    }
}
