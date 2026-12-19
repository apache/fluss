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

package org.apache.fluss.flink.source;

import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.flink.utils.FlinkTestBase;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.types.DataTypes;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.data.RowData;
import org.apache.flink.types.Row;
import org.apache.flink.util.CollectionUtil;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.server.testutils.RpcMessageTestUtils.createPartition;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** SQL inspection of live secondary indexes. */
public abstract class SecondaryIndexVirtualTableITCase extends FlinkTestBase {
    private final TablePath path = tableNames.tablePath(DEFAULT_DB, "orders");
    private final String name = path.getTableName();
    private final String data = "`" + name + "$index$indexes`";

    /** Creates two physical index buckets through the coordinator metadata manager. */
    public static long createIndexedTable(
            FlussClusterExtension cluster, TablePath path, boolean partitioned) throws Exception {
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", partitioned ? DataTypes.STRING() : DataTypes.INT());
        TableDescriptor.Builder builder = TableDescriptor.builder().distributedBy(2);
        if (partitioned) {
            schema.column("pt", DataTypes.STRING()).primaryKey("id", "pt");
            builder.partitionedBy("pt");
        } else {
            schema.primaryKey("id");
        }
        TableDescriptor descriptor =
                builder.schema(schema.index("indexes", "v").build())
                        .build()
                        .withReplicationFactor(1);
        BucketAssignment leader = BucketAssignment.of(0);
        TableAssignment buckets = TableAssignment.builder().add(0, leader).add(1, leader).build();
        long owner =
                cluster.getMetadataManager()
                        .createTableWithIndexes(
                                path,
                                cluster.getRemoteDataDir(),
                                descriptor,
                                partitioned ? null : buckets,
                                Collections.singletonMap("indexes", buckets),
                                ZkVersion.MATCH_ANY_VERSION.getVersion(),
                                false);
        long index =
                cluster.getZooKeeperClient()
                        .getIndexRegistrations(path, descriptor.getSchema())
                        .get("indexes")
                        .getIndexTableId();
        for (int bucket = 0; bucket < 2; bucket++) {
            cluster.waitAndGetLeaderReplica(new TableBucket(index, bucket));
        }
        if (!partitioned) {
            cluster.waitUntilTableReady(path);
        }
        return owner;
    }

    private TableEnvironment environment(EnvironmentSettings settings) {
        TableEnvironment env = TableEnvironment.create(settings);
        env.executeSql(
                "CREATE CATALOG idx WITH ('type'='fluss','bootstrap.servers'='"
                        + bootstrapServers
                        + "')");
        env.useCatalog("idx");
        env.useDatabase(DEFAULT_DB);
        env.getConfig().getConfiguration().setString("parallelism.default", "2");
        return env;
    }

    private static List<Row> query(TableEnvironment env, String sql) {
        return CollectionUtil.iteratorToList(env.executeSql(sql).collect());
    }

    @Test
    void testCatalogAndIndexContents() throws Exception {
        createIndexedTable(FLUSS_CLUSTER_EXTENSION, path, false);
        createTable(defaultTablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        TableEnvironment env = environment(EnvironmentSettings.inBatchMode());
        Catalog catalog = env.getCatalog("idx").get();
        assertThat(catalog.tableExists(new ObjectPath(DEFAULT_DB, name + "$index$indexes")))
                .isTrue();
        assertThat(catalog.tableExists(new ObjectPath(DEFAULT_DB, name + "$index$missing")))
                .isFalse();
        assertThat(query(env, "SHOW TABLES"))
                .contains(Row.of(name))
                .doesNotContain(Row.of(name + "$indexes"), Row.of(name + "$index$indexes"));
        assertThat(query(env, "SELECT index_name, bucket_count FROM `" + name + "$indexes` "))
                .containsExactly(Row.of("indexes", 2));
        assertThat(query(env, "SELECT * FROM `" + defaultTablePath.getTableName() + "$indexes` "))
                .isEmpty();
        for (String sql :
                new String[] {
                    "DROP TABLE " + data,
                    "ALTER TABLE " + data + " SET ('k'='v')",
                    "INSERT INTO " + data + " VALUES (1,2)"
                }) {
            assertThatThrownBy(() -> env.executeSql(sql)).hasStackTraceContaining("read-only");
        }
        assertThatThrownBy(() -> env.executeSql("SHOW PARTITIONS " + data))
                .hasStackTraceContaining("partitioned");
        TableEnvironment streaming = environment(EnvironmentSettings.inStreamingMode());
        assertThat(query(streaming, "SELECT index_name, bucket_count FROM `" + name + "$indexes`"))
                .containsExactly(Row.of("indexes", 2));
        try (Table table = conn.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, 3)).get();
            writer.upsert(row(1, 7)).get();
            writer.upsert(row(2, 7)).get();
            writer.upsert(row(3, null)).get();
            writer.upsert(row(4, 9)).get();
            writer.delete(row(4, 9)).get();
        }
        retry(
                Duration.ofSeconds(60),
                () ->
                        assertThat(query(env, "SELECT * FROM " + data))
                                .containsExactlyInAnyOrder(Row.of(7, 1), Row.of(7, 2)));
        assertThat(query(streaming, "SELECT * FROM " + data))
                .containsExactlyInAnyOrder(Row.of(7, 1), Row.of(7, 2));
        assertThat(query(env, "SELECT id FROM " + data + " WHERE v=7"))
                .containsExactlyInAnyOrder(Row.of(1), Row.of(2));
        assertThat(query(env, "SELECT id FROM " + data + " LIMIT 1")).hasSize(1);
    }

    @Test
    void testStaleIndexPlan() throws Exception {
        createIndexedTable(FLUSS_CLUSTER_EXTENSION, path, false);
        TableInfo owner = admin.getTableInfo(path).get();
        IndexTableInfo live = IndexFlinkTableSource.resolve(conn, owner, "indexes");
        IndexTableInfo stale =
                IndexTableInfo.derive(
                        owner,
                        owner.getSchema().getIndexes().get(0),
                        live.getTableId() + 1,
                        2,
                        Collections.emptyMap(),
                        null);
        assertStale(stale);
        admin.dropTable(path, false).get();
        assertStale(live);
    }

    private static void assertStale(IndexTableInfo index) {
        IndexSource source =
                new IndexSource(
                        clientConf,
                        index,
                        new int[] {0},
                        null,
                        -1,
                        TypeInformation.of(RowData.class));
        assertThatThrownBy(() -> source.createEnumerator(null))
                .isInstanceOf(FlussRuntimeException.class);
    }

    @Test
    void testDroppedPartition() throws Exception {
        long owner = createIndexedTable(FLUSS_CLUSTER_EXTENSION, path, true);
        PartitionSpec spec = new PartitionSpec(Collections.singletonMap("pt", "a"));
        long partition = createPartition(FLUSS_CLUSTER_EXTENSION, path, spec, false);
        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(owner, partition);
        try (Table table = conn.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, "blue", "a")).get();
            writer.upsert(row(2, "red", "a")).get();
        }
        TableEnvironment env = environment(EnvironmentSettings.inBatchMode());
        assertThat(env.from(data).getResolvedSchema().getColumnNames())
                .containsExactly("v", "id", "pt");
        String sql = "SELECT * FROM " + data;
        retry(
                Duration.ofSeconds(60),
                () ->
                        assertThat(query(env, sql))
                                .containsExactlyInAnyOrder(
                                        Row.of("blue", 1, "a"), Row.of("red", 2, "a")));
        String lookup = sql + " WHERE v='blue'";
        assertThat(query(env, lookup)).containsExactly(Row.of("blue", 1, "a"));
        admin.dropPartition(path, spec, false).get();
        retry(Duration.ofSeconds(60), () -> assertThat(query(env, sql)).isEmpty());
        assertThat(query(env, lookup)).isEmpty();
    }
}
