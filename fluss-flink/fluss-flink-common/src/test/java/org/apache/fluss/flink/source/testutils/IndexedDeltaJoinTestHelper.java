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

package org.apache.fluss.flink.source.testutils;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.writer.UpsertResult;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.kv.rocksdb.RocksDBKv;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.CloseableIterator;

import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.function.Executable;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.flink.utils.FlinkTestBase.createTableWithIndexes;
import static org.apache.fluss.flink.utils.FlinkTestBase.writeRows;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/** Shared indexed Delta Join scenarios for Flink integration tests. */
public final class IndexedDeltaJoinTestHelper {
    private final FlussClusterExtension cluster;
    private final Connection conn;
    private final StreamTableEnvironment env;
    private final TablePath orders;
    private final TablePath customers;
    private final TablePath sink;
    private final String sql;

    /** Creates the input and sink tables and verifies the Delta Join plan. */
    public IndexedDeltaJoinTestHelper(
            StreamTableEnvironment env,
            FlussClusterExtension cluster,
            Connection conn,
            boolean competing)
            throws Exception {
        this.cluster = cluster;
        this.conn = conn;
        TestTableNames names = new TestTableNames();
        String database = env.getCurrentDatabase();
        orders = names.tablePath(database, "orders");
        customers = names.tablePath(database, "customers");
        sink = names.tablePath(database, "joined_rows");
        this.env = env;
        createInput(orders, competing);
        createInput(customers, false);
        env.executeSql(
                "CREATE TABLE "
                        + sink.getTableName()
                        + " (oid INT, cid INT, amount INT, tier INT,"
                        + " o_user_id INT, o_region INT, o_category INT,"
                        + " c_user_id INT, c_region INT, c_category INT,"
                        + " PRIMARY KEY (oid, o_user_id, o_region, o_category,"
                        + " cid, c_user_id, c_region, c_category) NOT ENFORCED)"
                        + " WITH ('bucket.num'='1')");
        sql =
                "INSERT INTO "
                        + sink.getTableName()
                        + " SELECT o.id, c.id, o.val, c.val,"
                        + " o.user_id, o.region, o.category, c.user_id, c.region, c.category FROM "
                        + orders.getTableName()
                        + " o JOIN "
                        + customers.getTableName()
                        + " c ON o.user_id=c.user_id AND o.region=c.region"
                        + (competing ? " AND o.category=c.category" : "");
        assertThat(env.explainSql(sql)).contains("DeltaJoin(joinType=[InnerJoin]");
    }

    private void createInput(TablePath path, boolean competing) throws Exception {
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("user_id", DataTypes.INT())
                        .column("region", DataTypes.INT())
                        .column("category", DataTypes.INT())
                        .column("val", DataTypes.INT())
                        .primaryKey("id", "user_id", "region", "category")
                        .index("by_user", "user_id", "region");
        if (competing) {
            schema.index(
                    "by_category",
                    IndexType.SECONDARY,
                    Arrays.asList("user_id", "region", "category"),
                    IndexVisibility.ASYNC,
                    null);
        }
        createTableWithIndexes(
                cluster,
                path,
                TableDescriptor.builder()
                        .schema(schema.build())
                        .distributedBy(1, "id")
                        .property("table.delete.behavior", "IGNORE")
                        .build());
    }

    private void write(TablePath path, int id, int value) throws Exception {
        writeRows(conn, path, Collections.singletonList(row(id, id, 1, 7, value)), false);
    }

    private JobClient start() {
        return env.executeSql(sql).getJobClient().get();
    }

    private JobClient startWithSnapshots() throws Exception {
        for (TablePath path : Arrays.asList(orders, customers)) {
            write(path, 1, 10);
            cluster.triggerAndWaitSnapshot(path);
        }
        return start();
    }

    private void awaitRows(Row... expected) throws Exception {
        try (Table table = conn.getTable(sink)) {
            retry(
                    Duration.ofSeconds(60),
                    () -> {
                        assertThat(readRows(table)).containsExactlyInAnyOrder(expected);
                    });
        }
    }

    private static List<Row> readRows(Table table) throws Exception {
        List<Row> rows = new ArrayList<>();
        try (BatchScanner scanner = table.newScan().createBatchScanner()) {
            CloseableIterator<InternalRow> batch;
            while ((batch = scanner.pollBatch(Duration.ofSeconds(5))) != null) {
                try (CloseableIterator<InternalRow> records = batch) {
                    while (records.hasNext()) {
                        InternalRow row = records.next();
                        rows.add(
                                Row.of(row.getInt(0), row.getInt(1), row.getInt(2), row.getInt(3)));
                    }
                }
            }
        }
        return rows;
    }

    /** Verifies cross-input progress while the orders index is stalled. */
    public void interleave() throws Throwable {
        JobClient job = startWithSnapshots();
        try {
            awaitRows(Row.of(1, 1, 10, 10));
            withStalledIndex(
                    cluster,
                    conn,
                    orders,
                    "by_user",
                    row(2, 2, 1, 7, 20),
                    () -> {
                        write(customers, 2, 21);
                        write(customers, 1, 11);
                        awaitRows(Row.of(1, 1, 10, 11));
                    });
            write(orders, 1, 12);
            awaitRows(Row.of(1, 1, 12, 11), Row.of(2, 2, 20, 21));
        } finally {
            cancelAndWait(job);
        }
    }

    private void cancelAndWait(JobClient job) throws Exception {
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

    /** Restores both inputs while an order is committed but not yet indexed. */
    public void recover(File directory) throws Throwable {
        JobClient job = startWithSnapshots();
        Row initial = Row.of(1, 1, 10, 10);
        Row incremental = Row.of(2, 2, 22, 23);
        String savepoint;
        try {
            awaitRows(initial);
            write(orders, 2, 20);
            write(customers, 2, 21);
            awaitRows(initial, Row.of(2, 2, 20, 21));
            // Advance both inputs past id=2 before the savepoint so neither side has an in-flight
            // id=2 record left to emit after recovery.
            write(orders, 2, 22);
            awaitRows(initial, Row.of(2, 2, 22, 21));
            write(customers, 2, 23);
            awaitRows(initial, incremental);
            savepoint =
                    job.stopWithSavepoint(
                                    false,
                                    directory.toURI().toString(),
                                    SavepointFormatType.CANONICAL)
                            .get(60, TimeUnit.SECONDS);
        } catch (Throwable failure) {
            try {
                cancelAndWait(job);
            } catch (Exception cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
        Replica sinkReplica;
        try (Admin admin = conn.getAdmin()) {
            sinkReplica =
                    cluster.waitAndGetLeaderReplica(
                            new TableBucket(admin.getTableInfo(sink).get().getTableId(), 0));
        }
        long savedOffset = sinkReplica.getLogHighWatermark();
        env.getConfig().getConfiguration().setString("execution.state-recovery.path", savepoint);
        CompletableFuture<JobClient> restored = new CompletableFuture<>();
        try {
            withStalledIndex(
                    cluster,
                    conn,
                    orders,
                    "by_user",
                    row(3, 3, 1, 7, 30),
                    () -> {
                        write(customers, 3, 31);
                        restored.complete(start());
                        write(customers, 1, 11);
                        awaitRows(Row.of(1, 1, 10, 11), incremental);
                    });
            write(orders, 4, 40);
            write(customers, 4, 41);
            awaitRows(
                    Row.of(1, 1, 10, 11), incremental, Row.of(3, 3, 30, 31), Row.of(4, 4, 40, 41));
        } finally {
            if (restored.isDone()) {
                cancelAndWait(restored.get());
            }
        }
        long end = sinkReplica.getLogHighWatermark();
        assertNoReplay(savedOffset, end);
    }

    private void assertNoReplay(long start, long end) throws Exception {
        try (Table table = conn.getTable(sink);
                LogScanner scanner = table.newScan().createLogScanner()) {
            scanner.subscribe(0, start);
            Set<Integer> seen = new HashSet<>();
            long offset = start;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (offset < end && System.nanoTime() < deadline) {
                for (ScanRecord record : scanner.poll(Duration.ofSeconds(5))) {
                    int id = record.getRow().getInt(0);
                    assertThat(id).isNotEqualTo(2);
                    if (id != 1) {
                        seen.add(id);
                    }
                    offset = record.logOffset() + 1;
                }
            }
            assertThat(offset).isEqualTo(end);
            assertThat(seen).containsExactlyInAnyOrder(3, 4);
        }
    }

    /** Only the longer ASYNC index fits the lookup's one-candidate budget. */
    public void competingIndexes() throws Exception {
        write(orders, 1, 10);
        writeRows(conn, orders, Collections.singletonList(row(2, 1, 1, 8, 99)), false);
        write(customers, 1, 11);
        Replica main;
        try (Admin admin = conn.getAdmin()) {
            main =
                    cluster.waitAndGetLeaderReplica(
                            new TableBucket(admin.getTableInfo(orders).get().getTableId(), 0));
        }
        retry(
                Duration.ofSeconds(30),
                () ->
                        assertThat(main.getAllIndexAckedOffset())
                                .isEqualTo(main.getLogHighWatermark()));
        JobClient job = start();
        try {
            awaitRows(Row.of(1, 1, 10, 11));
        } finally {
            cancelAndWait(job);
        }
        String lookup =
                "SELECT o.id, o.val FROM (SELECT *, PROCTIME() AS pt FROM (VALUES (1, 1, 7)) AS v(uid, reg, cat)) p JOIN "
                        + orders.getTableName()
                        + " /*+ OPTIONS('lookup.allow-async-index'='true', 'client.lookup.secondary-index.max-candidates'='1') */ FOR SYSTEM_TIME AS OF p.pt AS o ON p.uid=o.user_id AND p.reg=o.region AND p.cat=o.category";
        try (org.apache.flink.util.CloseableIterator<Row> rows = env.executeSql(lookup).collect()) {
            assertThat(rows).toIterable().containsExactly(Row.of(1, 10));
        }
    }

    /** Runs assertions while a one-bucket table's committed write is not yet indexed. */
    public static void withStalledIndex(
            FlussClusterExtension cluster,
            Connection conn,
            TablePath path,
            String indexName,
            InternalRow record,
            Executable assertions)
            throws Throwable {
        try (Connection stalledConnection =
                        ConnectionFactory.createConnection(conn.getConfiguration());
                Table table = stalledConnection.getTable(path)) {
            TableInfo info = table.getTableInfo();
            long targetId =
                    cluster.getZooKeeperClient()
                            .getIndexRegistrations(path, info.getSchema())
                            .get(indexName)
                            .getIndexTableId();
            RocksDBKv target =
                    cluster.waitAndGetLeaderReplica(new TableBucket(targetId, 0))
                            .getKvTablet()
                            .getRocksDBKv();
            Replica main = cluster.waitAndGetLeaderReplica(new TableBucket(info.getTableId(), 0));
            long offset = main.getLogHighWatermark();
            retry(
                    Duration.ofSeconds(30),
                    () -> assertThat(main.getSyncIndexAckedOffset()).isEqualTo(offset));
            UpsertWriter writer = table.newUpsert().createWriter();
            CompletableFuture<UpsertResult> write;
            target.recordWriteRejected();
            try {
                write = writer.upsert(record);
                retry(
                        Duration.ofSeconds(30),
                        () -> assertThat(main.getLogHighWatermark()).isGreaterThan(offset));
                assertions.execute();
                assertThat(main.getSyncIndexAckedOffset()).isEqualTo(offset);
                assertThat(write).isNotDone();
            } finally {
                target.recordWriteSucceeded();
            }
            long end = write.get(30, TimeUnit.SECONDS).getLogEndOffset();
            retry(
                    Duration.ofSeconds(30),
                    () -> assertThat(main.getSyncIndexAckedOffset()).isGreaterThanOrEqualTo(end));
        }
    }
}
