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

package org.apache.fluss.flink.utils;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.TableWriter;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.cluster.TabletServerInfo;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableDescriptor.TableDistribution;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;

import org.apache.flink.core.execution.JobClient;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.test.util.AbstractTestBase;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.config.ConfigOptions.NoKeyAssigner.ROUND_ROBIN;
import static org.apache.fluss.server.utils.TableAssignmentUtils.generateAssignment;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A base class for testing with Fluss cluster prepared. */
public class FlinkTestBase extends AbstractTestBase {

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setClusterConf(
                            new Configuration()
                                    // not to clean snapshots for test purpose
                                    .set(ConfigOptions.KV_MAX_RETAINED_SNAPSHOTS, Integer.MAX_VALUE)
                                    // use a short interval so that if the initial 0ms
                                    // auto-partition
                                    // task is skipped (e.g. transient ZK error in CI), the retry
                                    // fires quickly and partitions are created within the
                                    // waitUntilPartitionsCreated timeout
                                    .set(
                                            ConfigOptions.AUTO_PARTITION_CHECK_INTERVAL,
                                            Duration.ofSeconds(5)))
                    .setNumOfTabletServers(3)
                    .build();

    protected static final int DEFAULT_BUCKET_NUM = 3;

    protected static final Schema DEFAULT_PK_TABLE_SCHEMA =
            Schema.newBuilder()
                    .primaryKey("id")
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .build();

    protected static final Schema DEFAULT_LOG_TABLE_SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .build();

    protected static final TableDescriptor DEFAULT_PK_TABLE_DESCRIPTOR =
            TableDescriptor.builder()
                    .schema(DEFAULT_PK_TABLE_SCHEMA)
                    .distributedBy(DEFAULT_BUCKET_NUM, "id")
                    .build();

    protected static final TableDescriptor DEFAULT_LOG_TABLE_DESCRIPTOR =
            TableDescriptor.builder()
                    .schema(DEFAULT_LOG_TABLE_SCHEMA)
                    .distributedBy(DEFAULT_BUCKET_NUM, "id")
                    .build();

    protected static final TableDescriptor DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR =
            TableDescriptor.builder()
                    .schema(
                            Schema.newBuilder()
                                    .column("id", DataTypes.INT())
                                    .column("name", DataTypes.STRING())
                                    .build())
                    .distributedBy(DEFAULT_BUCKET_NUM)
                    .partitionedBy("name")
                    .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                    .property(
                            ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT,
                            AutoPartitionTimeUnit.YEAR)
                    .build();

    protected static final TableDescriptor DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR =
            TableDescriptor.builder()
                    .schema(
                            Schema.newBuilder()
                                    .column("id", DataTypes.INT())
                                    .column("name", DataTypes.STRING())
                                    .column("date", DataTypes.STRING())
                                    .primaryKey("id", "date")
                                    .build())
                    .distributedBy(DEFAULT_BUCKET_NUM)
                    .partitionedBy("date")
                    .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                    .property(
                            ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT,
                            AutoPartitionTimeUnit.YEAR)
                    .build();

    protected static final String DEFAULT_DB = "test-flink-db";

    protected static Connection conn;
    protected static Admin admin;

    protected static Configuration clientConf;
    protected static String bootstrapServers;

    protected final TestTableNames tableNames = new TestTableNames();

    protected final TablePath defaultTablePath =
            tableNames.tablePath(DEFAULT_DB, "test-flink-table");

    @BeforeAll
    protected static void beforeAll() {
        clientConf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
        clientConf.set(ConfigOptions.CLIENT_WRITER_BUCKET_NO_KEY_ASSIGNER, ROUND_ROBIN);
        bootstrapServers = FLUSS_CLUSTER_EXTENSION.getBootstrapServers();
        conn = ConnectionFactory.createConnection(clientConf);
        admin = conn.getAdmin();
    }

    @BeforeEach
    public void beforeEach() throws Exception {
        admin.createDatabase(DEFAULT_DB, DatabaseDescriptor.EMPTY, true).get();
    }

    @AfterAll
    static void afterAll() throws Exception {
        if (admin != null) {
            admin.close();
            admin = null;
        }

        if (conn != null) {
            conn.close();
            conn = null;
        }
    }

    protected long createTable(TablePath tablePath, TableDescriptor tableDescriptor)
            throws Exception {
        admin.createTable(tablePath, tableDescriptor, true).get();
        return admin.getTableInfo(tablePath).get().getTableId();
    }

    /**
     * Registers a table with secondary indexes directly in metadata until server-side indexed DDL
     * is enabled.
     */
    protected static void createTableWithIndexes(TablePath path, TableDescriptor descriptor)
            throws Exception {
        createTableWithIndexes(FLUSS_CLUSTER_EXTENSION, path, descriptor);
    }

    /** Registers an indexed table in the supplied test cluster. */
    public static void createTableWithIndexes(
            FlussClusterExtension cluster, TablePath path, TableDescriptor descriptor)
            throws Exception {
        int numServers = cluster.getTabletServers().size();
        int mainBuckets =
                descriptor
                        .getTableDistribution()
                        .flatMap(TableDistribution::getBucketCount)
                        .orElse(1);
        Map<String, TableAssignment> indexBuckets = new HashMap<>();
        for (Schema.Index index : descriptor.getSchema().getIndexes()) {
            int count = Optional.ofNullable(index.getBucketCount()).orElse(mainBuckets);
            indexBuckets.put(index.getIndexName(), bucketAssignment(count, numServers, 1));
        }
        cluster.getMetadataManager()
                .createTableWithIndexes(
                        path,
                        cluster.getRemoteDataDir(),
                        descriptor.withReplicationFactor(1),
                        descriptor.isPartitioned()
                                ? null
                                : bucketAssignment(mainBuckets, numServers, 0),
                        indexBuckets,
                        ZkVersion.MATCH_ANY_VERSION.getVersion(),
                        false);
        if (!descriptor.isPartitioned()) {
            cluster.waitUntilTableReady(path);
        }
        for (IndexRegistration registration :
                cluster.getZooKeeperClient()
                        .getIndexRegistrations(path, descriptor.getSchema())
                        .values()) {
            for (int bucket = 0; bucket < registration.getBucketCount(); bucket++) {
                cluster.waitUntilAllReplicaReady(
                        new TableBucket(registration.getIndexTableId(), bucket));
            }
        }
    }

    private static TableAssignment bucketAssignment(int count, int numServers, int offset) {
        TableAssignment.Builder builder = TableAssignment.builder();
        for (int bucket = 0; bucket < count; bucket++) {
            builder.add(bucket, BucketAssignment.of((bucket + offset) % numServers));
        }
        return builder.build();
    }

    /** Creates a partition and waits for its buckets to be ready. */
    protected static void createPartitionAndWait(
            TablePath path, String partitionKey, String partitionValue) throws Exception {
        PartitionSpec spec =
                new PartitionSpec(Collections.singletonMap(partitionKey, partitionValue));
        admin.createPartition(path, spec, false).get();
        long partitionId =
                admin.listPartitionInfos(path).get().stream()
                        .filter(info -> spec.equals(info.getPartitionSpec()))
                        .findFirst()
                        .get()
                        .getPartitionId();
        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(
                admin.getTableInfo(path).get().getTableId(), partitionId);
    }

    /** Verifies Delta Join execution with SYNC indexes and rejection of ASYNC-only indexes. */
    protected static void assertSecondaryIndexDeltaJoin(
            TableEnvironment tEnv, TestTableNames tableNames) throws Exception {
        tEnv.getConfig()
                .getConfiguration()
                .setString("table.exec.delta-join.cache-enabled", "false");
        String orders = tableNames.tableName("orders");
        String customers = tableNames.tableName("customers");
        String sink = tableNames.tableName("sink");
        TablePath ordersPath = TablePath.of(DEFAULT_DB, orders);
        TablePath customersPath = TablePath.of(DEFAULT_DB, customers);
        TablePath sinkPath = TablePath.of(DEFAULT_DB, sink);
        createTableWithIndexes(ordersPath, indexedOrders(IndexVisibility.SYNC));
        Schema customerSchema =
                Schema.newBuilder()
                        .column("c_id", DataTypes.INT())
                        .column("c_user_id", DataTypes.INT())
                        .column("c_region", DataTypes.INT())
                        .column("tier", DataTypes.INT())
                        .column("pt", DataTypes.STRING())
                        .primaryKey("c_id", "pt")
                        .index(
                                "by_customer",
                                IndexType.SECONDARY,
                                Arrays.asList("c_user_id", "c_region"),
                                IndexVisibility.SYNC,
                                2)
                        .build();
        createTableWithIndexes(
                customersPath,
                TableDescriptor.builder()
                        .schema(customerSchema)
                        .partitionedBy("pt")
                        .distributedBy(3, "c_id")
                        .customProperty("scan.partition.discovery.interval", "1s")
                        .property("table.merge-engine", "first_row")
                        .build());
        tEnv.executeSql(
                "CREATE TABLE "
                        + sink
                        + " (order_id INT, c_id INT, amount INT, tier INT, "
                        + "o_pt STRING, c_pt STRING, PRIMARY KEY (order_id, o_pt, c_id, c_pt) NOT ENFORCED) "
                        + "WITH ('connector' = 'fluss', 'bucket.num' = '3')");
        String sql =
                "INSERT INTO %s SELECT o.order_id, c.c_id, o.amount, c.tier, o.pt, c.pt FROM %s o "
                        + "INNER JOIN %s c ON o.user_id = c.c_user_id AND o.region = c.c_region";
        String syncSql = String.format(sql, sink, orders, customers);
        assertThat(tEnv.explainSql(syncSql)).contains("DeltaJoin(joinType=[InnerJoin]");

        for (String pt : Arrays.asList("p1", "p2")) {
            createPartitionAndWait(ordersPath, "pt", pt);
            createPartitionAndWait(customersPath, "pt", pt);
        }
        writeRows(
                conn,
                ordersPath,
                Arrays.asList(row(1, 10, 1, 100, "p1"), row(2, 20, 2, 200, "p2")),
                false);
        writeRows(
                conn,
                customersPath,
                Arrays.asList(row(100, 10, 1, 5, "p1"), row(200, 20, 2, 6, "p2")),
                false);
        JobClient job = tEnv.executeSql(syncSql).getJobClient().get();
        try {
            Row first = Row.of(1, 100, 100, 5, "p1", "p1");
            Row second = Row.of(2, 200, 200, 6, "p2", "p2");
            awaitIntRows(sinkPath, first, second);

            createPartitionAndWait(ordersPath, "pt", "p3");
            createPartitionAndWait(customersPath, "pt", "p3");
            writeRows(
                    conn,
                    customersPath,
                    Collections.singletonList(row(101, 10, 1, 7, "p3")),
                    false);
            writeRows(conn, ordersPath, Collections.singletonList(row(3, 10, 1, 300, "p3")), false);
            awaitIntRows(
                    sinkPath,
                    first,
                    Row.of(1, 101, 100, 7, "p1", "p3"),
                    Row.of(3, 100, 300, 5, "p3", "p1"),
                    Row.of(3, 101, 300, 7, "p3", "p3"),
                    second);
        } finally {
            cancelAndWait(job);
        }

        String asyncOrders = tableNames.tableName("async_orders");
        createTableWithIndexes(
                TablePath.of(DEFAULT_DB, asyncOrders), indexedOrders(IndexVisibility.ASYNC));
        String asyncSql = String.format(sql, sink, asyncOrders, customers);
        assertThatThrownBy(() -> tEnv.explainSql(asyncSql))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("doesn't support to do delta join optimization");
    }

    /**
     * Waits for a table of non-null INT and STRING columns to contain exactly the expected rows.
     */
    protected static void awaitIntRows(TablePath tablePath, Row... expected) {
        awaitIntRows(conn, tablePath, -1, expected);
    }

    /** Checks leading INT and STRING columns, or all columns when numColumns is non-positive. */
    public static void awaitIntRows(
            Connection conn, TablePath tablePath, int numColumns, Row... expected) {
        retry(
                Duration.ofSeconds(60),
                () -> {
                    List<Row> rows = new ArrayList<>();
                    try (Table table = conn.getTable(tablePath);
                            BatchScanner scanner = table.newScan().createBatchScanner()) {
                        RowType rowType = table.getTableInfo().getRowType();
                        while (true) {
                            try (CloseableIterator<InternalRow> batch =
                                    scanner.pollBatch(Duration.ofSeconds(5))) {
                                if (batch == null) {
                                    break;
                                }
                                while (batch.hasNext()) {
                                    InternalRow record = batch.next();
                                    int arity =
                                            numColumns > 0 ? numColumns : record.getFieldCount();
                                    Row result = new Row(arity);
                                    for (int i = 0; i < result.getArity(); i++) {
                                        switch (rowType.getTypeAt(i).getTypeRoot()) {
                                            case INTEGER:
                                                result.setField(i, record.getInt(i));
                                                break;
                                            case STRING:
                                                result.setField(i, record.getString(i).toString());
                                                break;
                                            default:
                                                throw new IllegalArgumentException(
                                                        "Unsupported column type: "
                                                                + rowType.getTypeAt(i));
                                        }
                                    }
                                    rows.add(result);
                                }
                            }
                        }
                    }
                    assertThat(rows).containsExactlyInAnyOrder(expected);
                });
    }

    /** Cancels the job and waits for a globally terminal state. */
    public static void cancelAndWait(JobClient job) throws Exception {
        try {
            job.cancel().get(30, TimeUnit.SECONDS);
        } catch (ExecutionException failure) {
            if (!job.getJobStatus().get().isGloballyTerminalState()) {
                throw failure;
            }
            return;
        }
        retry(
                Duration.ofSeconds(30),
                () -> assertThat(job.getJobStatus().get().isGloballyTerminalState()).isTrue());
    }

    private static TableDescriptor indexedOrders(IndexVisibility visibility) {
        Schema schema =
                Schema.newBuilder()
                        .column("order_id", DataTypes.INT())
                        .column("user_id", DataTypes.INT())
                        .column("region", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("pt", DataTypes.STRING())
                        .primaryKey("order_id", "pt")
                        .index(
                                "by_user",
                                IndexType.SECONDARY,
                                Arrays.asList("user_id", "region"),
                                visibility,
                                2)
                        .build();
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("pt")
                        .distributedBy(3, "order_id")
                        .customProperty("scan.partition.discovery.interval", "1s")
                        .property("table.merge-engine", "first_row");
        if (visibility == IndexVisibility.ASYNC) {
            builder.customProperty("lookup.allow-async-index", "true");
        }
        return builder.build();
    }

    /**
     * Wait until the default number of partitions is created. Return the map from partition id to
     * partition name.
     */
    public static Map<Long, String> waitUntilPartitions(
            ZooKeeperClient zooKeeperClient, TablePath tablePath) {
        return waitUntilPartitions(
                zooKeeperClient,
                tablePath,
                ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE.defaultValue());
    }

    /**
     * Wait until the given number of partitions is created. Return the map from partition id to
     * partition name.
     */
    public static Map<Long, String> waitUntilPartitions(
            ZooKeeperClient zooKeeperClient, TablePath tablePath, int expectPartitions) {
        return waitValue(
                () -> {
                    Map<Long, String> gotPartitions =
                            zooKeeperClient.getPartitionIdAndNames(tablePath);
                    return expectPartitions == gotPartitions.size()
                            ? Optional.of(gotPartitions)
                            : Optional.empty();
                },
                Duration.ofMinutes(1),
                String.format("expect %d table partition has not been created", expectPartitions));
    }

    public static Map<Long, String> createPartitions(
            ZooKeeperClient zkClient, TablePath tablePath, List<String> partitionsToCreate)
            throws Exception {
        MetadataManager metadataManager =
                new MetadataManager(
                        zkClient,
                        new Configuration(),
                        new LakeCatalogDynamicLoader(new Configuration(), null, false));
        TableInfo tableInfo = metadataManager.getTable(tablePath);
        Map<Long, String> newPartitionIds = new HashMap<>();
        for (String partition : partitionsToCreate) {
            long partitionId = zkClient.getPartitionIdAndIncrement();
            newPartitionIds.put(partitionId, partition);
            TableAssignment assignment =
                    generateAssignment(
                            tableInfo.getNumBuckets(),
                            tableInfo.getTableConfig().getReplicationFactor(),
                            new TabletServerInfo[] {
                                new TabletServerInfo(0, "rack0"),
                                new TabletServerInfo(1, "rack1"),
                                new TabletServerInfo(2, "rack2")
                            });

            // register partition assignments and metadata
            zkClient.registerPartitionAssignmentAndMetadata(
                    partitionId,
                    partition,
                    new PartitionAssignment(
                            tableInfo.getTableId(), assignment.getBucketAssignments()),
                    zkClient.getDefaultRemoteDataDir(),
                    tablePath,
                    tableInfo.getTableId(),
                    tableInfo.getNumBuckets());
        }
        return newPartitionIds;
    }

    public static void dropPartitions(
            ZooKeeperClient zkClient, TablePath tablePath, Set<String> droppedPartitions)
            throws Exception {
        for (String partition : droppedPartitions) {
            zkClient.deletePartition(tablePath, partition);
        }
    }

    public static List<String> writeRowsToPartition(
            Connection connection, TablePath tablePath, Collection<String> partitions)
            throws Exception {
        List<InternalRow> rows = new ArrayList<>();
        List<String> expectedRowValues = new ArrayList<>();
        for (Object partition : partitions) {
            for (int i = 0; i < 10; i++) {
                rows.add(row(i, "v1", partition));
                expectedRowValues.add(String.format("+I[%d, v1, %s]", i, partition));
            }
        }
        // write records
        writeRows(connection, tablePath, rows, false);
        return expectedRowValues;
    }

    public static void writeRows(
            Connection connection, TablePath tablePath, List<InternalRow> rows, boolean append)
            throws Exception {
        try (Table table = connection.getTable(tablePath)) {
            TableWriter tableWriter;
            if (append) {
                tableWriter = table.newAppend().createWriter();
            } else {
                tableWriter = table.newUpsert().createWriter();
            }
            for (InternalRow row : rows) {
                if (tableWriter instanceof AppendWriter) {
                    ((AppendWriter) tableWriter).append(row);
                } else {
                    ((UpsertWriter) tableWriter).upsert(row);
                }
            }
            tableWriter.flush();
        }
    }
}
