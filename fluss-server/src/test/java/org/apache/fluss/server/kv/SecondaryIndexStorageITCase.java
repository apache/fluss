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

package org.apache.fluss.server.kv;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordBatchFactory;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordFactory;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.log.LogOffsetMetadata;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.testutils.RpcMessageTestUtils;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.FlussPaths;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.time.Duration;
import java.util.Collections;

import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newDropPartitionRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newFetchLogRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newLookupRequest;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Integration coverage for the storage lifecycle of physical secondary indexes. */
class SecondaryIndexStorageITCase {
    private static final TableAssignment ASSIGNMENT =
            TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
    private static final String INDEX_NAME = "by_value";

    @RegisterExtension
    static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(1)
                    .setClusterConf(
                            new Configuration()
                                    .set(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 1)
                                    .set(ConfigOptions.KV_SNAPSHOT_INTERVAL, Duration.ofHours(1)))
                    .build();

    private final TestTableNames tableNames = new TestTableNames();

    @Test
    void testIndexRpcGuards() throws Exception {
        TablePath path = newTestPath("guards");
        TableDescriptor descriptor = descriptor(false);
        createIndexedTable(path, descriptor);
        long index = indexId(path, descriptor.getSchema());
        FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(new TableBucket(index, 0));
        TabletServerGateway gateway = FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(0);
        assertThat(
                        gateway.fetchLog(newFetchLogRequest(-1, index, 0, 0L))
                                .get()
                                .getTablesRespsList()
                                .get(0)
                                .getBucketsRespsList()
                                .get(0)
                                .getErrorCode())
                .isEqualTo(Errors.INVALID_TABLE_EXCEPTION.code());
        assertThatThrownBy(
                        () ->
                                gateway.lookup(
                                                newLookupRequest(index, 0, new byte[] {1})
                                                        .setInsertIfNotExists(true))
                                        .get())
                .hasRootCauseInstanceOf(InvalidTableException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPhysicalIndexLifecycle(boolean dropDatabase) throws Exception {
        TablePath path = newTestPath("lifecycle");
        TableDescriptor descriptor = descriptor(false);
        long owner = createIndexedTable(path, descriptor);
        long index = indexId(path, descriptor.getSchema());
        Replica replica =
                FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(new TableBucket(index, 0));
        assertThat(((IndexTableInfo) replica.getTableInfo()).getMainTableId()).isEqualTo(owner);
        File localLog = replica.getLogTablet().getLogDir();
        TabletServerMetadataCache metadata =
                FLUSS_CLUSTER_EXTENSION.getTabletServerById(0).getMetadataCache();
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(metadata.getSnapshot().getBucketMetadataForTable(index))
                                .containsKey(0));
        File localKv = replica.getKvTablet().getKvTabletDir();
        String remoteDataDir = FLUSS_CLUSTER_EXTENSION.getRemoteDataDir();
        FsPath logRoot = remoteIndexDir(FlussPaths.remoteLogDir(remoteDataDir), path, owner, index);
        FsPath kvRoot = remoteIndexDir(FlussPaths.remoteKvDir(remoteDataDir), path, owner, index);
        logRoot.getFileSystem().mkdirs(logRoot);
        kvRoot.getFileSystem().mkdirs(kvRoot);
        MetadataManager manager = FLUSS_CLUSTER_EXTENSION.getMetadataManager();
        if (dropDatabase) {
            manager.dropDatabase(path.getDatabaseName(), false, true);
        } else {
            manager.dropTable(path, false);
        }
        retry(
                Duration.ofMinutes(1),
                () -> {
                    assertThat(
                                    FLUSS_CLUSTER_EXTENSION
                                            .getZooKeeperClient()
                                            .getTableAssignment(index))
                            .isEmpty();
                    assertThat(metadata.getSnapshot().getBucketMetadataForTable(index)).isEmpty();
                    assertThat(
                                    FLUSS_CLUSTER_EXTENSION
                                            .getZooKeeperClient()
                                            .getIndexRegistrations(path, descriptor.getSchema()))
                            .isEmpty();
                    assertThat(localKv).doesNotExist();
                    assertThat(localLog).doesNotExist();
                    assertThat(logRoot.getFileSystem().exists(logRoot)).isFalse();
                    assertThat(kvRoot.getFileSystem().exists(kvRoot)).isFalse();
                });
    }

    @Test
    void testPartitionDropFiltersIndexAtTabletServer() throws Exception {
        TablePath path = newTestPath("partitioned_index");
        TableDescriptor descriptor = descriptor(true);
        createIndexedTable(path, descriptor);
        long index = indexId(path, descriptor.getSchema());
        Replica replica =
                FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(new TableBucket(index, 0));
        PartitionSpec spec = new PartitionSpec(Collections.singletonMap("pt", "p"));
        long partition =
                RpcMessageTestUtils.createPartition(FLUSS_CLUSTER_EXTENSION, path, spec, false);
        byte[] key = putIndexRow(replica, 7, partition, 1, "p");
        assertThat(replica.getKvTablet().lookupPhysicalKey(key).isPresent()).isTrue();
        FLUSS_CLUSTER_EXTENSION
                .newCoordinatorClient()
                .dropPartition(newDropPartitionRequest(path, spec, false))
                .get();
        retry(
                Duration.ofSeconds(30),
                () ->
                        assertThat(replica.getKvTablet().lookupPhysicalKey(key).isPresent())
                                .isFalse());
    }

    private static FsPath remoteIndexDir(FsPath root, TablePath path, long owner, long index) {
        return FlussPaths.remoteIndexDir(root, path, owner, INDEX_NAME, index);
    }

    private static byte[] putIndexRow(Replica replica, Object... fields) throws Exception {
        TableInfo info = replica.getTableInfo();
        RowType rowType = info.getRowType();
        byte[] logicalKey =
                KeyEncoder.ofIndexKeyEncoder(rowType, info.getPhysicalPrimaryKeys())
                        .encodeKey(row(fields));
        KvTablet tablet = replica.getKvTablet();
        tablet.putAsLeader(
                KvRecordBatchFactory.of((short) info.getSchemaId())
                        .ofRecords(KvRecordFactory.of(rowType).ofRecord(logicalKey, fields)),
                null);
        long end = replica.getLogTablet().localLogEndOffset();
        replica.getLogTablet().maybeIncrementHighWatermark(new LogOffsetMetadata(end));
        flushAndWait(tablet, end);
        return KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, logicalKey);
    }

    private TablePath newTestPath(String name) {
        return TablePath.of(tableNames.tablePath("test_db", name).getTableName(), "orders");
    }

    private static long createIndexedTable(TablePath path, TableDescriptor descriptor)
            throws Exception {
        MetadataManager manager = FLUSS_CLUSTER_EXTENSION.getMetadataManager();
        manager.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, false);
        return manager.createTableWithIndexes(
                path,
                FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                descriptor,
                descriptor.isPartitioned() ? null : ASSIGNMENT,
                Collections.singletonMap(INDEX_NAME, ASSIGNMENT),
                ZkVersion.MATCH_ANY_VERSION.getVersion(),
                false);
    }

    private static long indexId(TablePath path, Schema schema) throws Exception {
        return FLUSS_CLUSTER_EXTENSION
                .getZooKeeperClient()
                .getIndexRegistrations(path, schema)
                .get(INDEX_NAME)
                .getIndexTableId();
    }

    private static TableDescriptor descriptor(boolean partitioned) {
        Schema.Builder schema =
                Schema.newBuilder().column("id", DataTypes.INT()).column("v", DataTypes.INT());
        TableDescriptor.Builder descriptor = TableDescriptor.builder().distributedBy(1);
        if (partitioned) {
            schema.column("pt", DataTypes.STRING()).primaryKey("id", "pt");
            descriptor.partitionedBy("pt");
        } else {
            schema.primaryKey("id");
        }
        return descriptor
                .schema(schema.index(INDEX_NAME, "v").build())
                .build()
                .withReplicationFactor(1);
    }
}
