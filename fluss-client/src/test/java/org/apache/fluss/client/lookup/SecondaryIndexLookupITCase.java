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

package org.apache.fluss.client.lookup;

import org.apache.fluss.bucketing.FlussBucketingFunction;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.LookupLimitExceededException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordBatchFactory;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordFactory;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.server.log.LogOffsetMetadata;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.createPartition;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** End-to-end global index lookups. */
class SecondaryIndexLookupITCase {
    @RegisterExtension
    static final FlussClusterExtension CLUSTER = FlussClusterExtension.builder().build();

    public static class IndexKey {
        public Integer n = 8;
        public Integer v = 7;
    }

    private final TablePath path = new TestTableNames().tablePath("test_db", "orders");
    private final GenericRow key = row(8, 7);
    private long tableId;
    private Replica replica;

    private void createTable(boolean partitioned) throws Exception {
        createTable(partitioned, false);
    }

    private void createTable(boolean partitioned, boolean secondIndex) throws Exception {
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT().copy(false))
                        .column("n", DataTypes.INT());
        TableDescriptor.Builder descriptor = TableDescriptor.builder().distributedBy(2);
        if (partitioned) {
            builder.column("pt", DataTypes.STRING()).primaryKey("id", "pt");
            descriptor.partitionedBy("pt");
        } else {
            builder.primaryKey("id");
        }
        builder.index("idx", "v", "n");
        if (secondIndex) {
            builder.index("by_n", "n");
        }
        Schema schema = builder.build();
        long index = createIndexedTable(descriptor.schema(schema).build());
        if (!partitioned) {
            CLUSTER.waitUntilTableReady(path);
        }
        byte[] prefix =
                KeyEncoder.ofIndexKeyEncoder(schema.getRowType(), Arrays.asList("v", "n"))
                        .encodeKey(row(1, 7, 8));
        replica =
                CLUSTER.waitAndGetLeaderReplica(
                        new TableBucket(index, FlussBucketingFunction.bucketForRowKey(prefix, 2)));
    }

    private long createIndexedTable(TableDescriptor descriptor) throws Exception {
        BucketAssignment leader = BucketAssignment.of(0);
        TableAssignment buckets = TableAssignment.builder().add(0, leader).add(1, leader).build();
        Map<String, TableAssignment> assignments = new HashMap<>();
        descriptor
                .getSchema()
                .getIndexes()
                .forEach(index -> assignments.put(index.getIndexName(), buckets));
        CLUSTER.getMetadataManager()
                .createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true);
        tableId =
                CLUSTER.getMetadataManager()
                        .createTableWithIndexes(
                                path,
                                CLUSTER.getRemoteDataDir(),
                                descriptor.withReplicationFactor(1),
                                descriptor.isPartitioned() ? null : buckets,
                                assignments,
                                ZkVersion.MATCH_ANY_VERSION.getVersion(),
                                false);
        return CLUSTER.getZooKeeperClient()
                .getIndexRegistrations(path, descriptor.getSchema())
                .get("idx")
                .getIndexTableId();
    }

    @Test
    void testPartitionedPrefixTakesPrecedenceOverIndex() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .column("pt", DataTypes.STRING())
                        .primaryKey("a", "b", "id", "pt")
                        .index("idx", "a", "b", "pt")
                        .build();
        long index =
                createIndexedTable(
                        TableDescriptor.builder()
                                .schema(schema)
                                .partitionedBy("pt")
                                .distributedBy(2, "a")
                                .build());
        CLUSTER.waitAndGetLeaderReplica(new TableBucket(index, 0));
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Table table = connection.getTable(path)) {
            Lookup lookup = table.newLookup();
            assertThat(lookup.lookupBy("a", "pt", "b").createLookuper())
                    .isInstanceOf(PrefixKeyLookuper.class);
            assertThat(lookup.lookupBy("b", "pt", "a").createLookuper())
                    .isInstanceOf(SecondaryIndexLookuper.class);
        }
    }

    @Test
    void testBoundLookupAfterIndexDrop() throws Exception {
        createTable(false, true);
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Table table = connection.getTable(path)) {
            table.newUpsert().createWriter().upsert(row(1, 7, 8)).get();
            Lookuper bound = table.newLookup().lookupBy("n", "v").createLookuper();
            retry(
                    Duration.ofSeconds(30),
                    () ->
                            assertThat(bound.lookup(key).get().getRowList())
                                    .extracting(result -> result.getInt(0))
                                    .containsExactly(1));
            connection
                    .getAdmin()
                    .alterTable(
                            path, Collections.singletonList(TableChange.dropIndex("idx")), false)
                    .get();
            retry(Duration.ofSeconds(30), () -> assertRetired(bound));
            try (Table updated = connection.getTable(path)) {
                Lookuper remaining = updated.newLookup().lookupBy("n").createLookuper();
                retry(
                        Duration.ofSeconds(30),
                        () ->
                                assertThat(remaining.lookup(row(8)).get().getRowList())
                                        .extracting(result -> result.getInt(0))
                                        .containsExactly(1));
            }
        }
    }

    @Test
    void testDropIndexesOnPartitionedTable() throws Exception {
        createTable(true, true);
        try (Connection connection =
                ConnectionFactory.createConnection(CLUSTER.getClientConfig())) {
            Admin admin = connection.getAdmin();
            admin.createPartition(path, spec("before"), false).get();
            TableChange drop = TableChange.dropIndex("idx");
            assertThatThrownBy(
                            () ->
                                    admin.alterTable(
                                                    path,
                                                    Arrays.asList(drop, TableChange.set("x", "y")),
                                                    false)
                                            .get())
                    .hasCauseInstanceOf(InvalidAlterTableException.class)
                    .hasMessageContaining("cannot be combined");
            admin.alterTable(path, Arrays.asList(drop, TableChange.dropIndex("by_n")), false).get();
            assertThat(admin.getTableInfo(path).get().getSchema().getIndexes()).isEmpty();
            admin.dropPartition(path, spec("before"), false).get();
            admin.createPartition(path, spec("after"), false).get();
            admin.dropPartition(path, spec("after"), false).get();
        }
    }

    @Test
    void testRevalidationAndTableDrop() throws Exception {
        createTable(false);
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Table table = connection.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            for (int id : new int[] {1, 2}) {
                writer.upsert(row(id, 7, 8)).get();
                seed(7, 8, id);
            }
            Lookup lookup = table.newLookup().lookupBy("n", "v");
            Lookuper reader = lookup.createLookuper();
            assertThat(reader.lookup(key).get().getRowList())
                    .extracting(r -> r.getInt(0))
                    .containsExactlyInAnyOrder(1, 2);
            assertThat(reader.lookup(row(8, null)).get().getRowList()).isEmpty();
            writer.upsert(row(1, 9, 8)).get();
            TypedLookuper<IndexKey> typed = lookup.createTypedLookuper(IndexKey.class);
            assertThat(typed.lookup(new IndexKey()).get().getSingletonRow().getInt(0)).isEqualTo(2);
            writer.delete(row(2, 7, 8)).get();
            assertThat(reader.lookup(key).get().getRowList()).isEmpty();
            connection.getAdmin().dropTable(path, false).get();
            retry(Duration.ofSeconds(30), () -> assertRetired(reader));
            assertRetired(reader);
        }
    }

    private void assertRetired(Lookuper reader) {
        assertThatThrownBy(() -> reader.lookup(key).get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TableNotExistException.class)
                .hasMessageContaining("Replan");
    }

    @Test
    void testGlobalLookupAcrossPartitionRecreation() throws Exception {
        createTable(true);
        addPartition("p");
        addPartition("q");
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Table table = connection.getTable(path)) {
            Lookuper reader = table.newLookup().lookupBy("n", "v").createLookuper();
            assertThat(reader.lookup(key).get().getRowList())
                    .extracting(r -> r.getString(3).toString())
                    .containsExactlyInAnyOrder("p", "q");
            for (String pt : Arrays.asList("p", "q")) {
                connection.getAdmin().dropPartition(path, spec(pt), false).get();
            }
            retry(
                    Duration.ofSeconds(30),
                    () -> assertThat(reader.lookup(key).get().getRowList()).isEmpty());
            addPartition("p");
            retry(
                    Duration.ofSeconds(30),
                    () ->
                            assertThat(reader.lookup(key).get().getRowList())
                                    .extracting(r -> r.getString(3).toString())
                                    .containsExactly("p"));
        }
    }

    private static PartitionSpec spec(String pt) {
        return new PartitionSpec(Collections.singletonMap("pt", pt));
    }

    private void addPartition(String pt) throws Exception {
        long partition = createPartition(CLUSTER, path, spec(pt), false);
        CLUSTER.waitUntilTablePartitionReady(tableId, partition);
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Table table = connection.getTable(path)) {
            table.newUpsert().createWriter().upsert(row(1, 7, 8, pt)).get();
            seed(7, 8, partition, 1, pt);
        }
    }

    @Test
    void testCandidateLimitBeforeValidation() throws Exception {
        createTable(false);
        for (int id = 1; id <= 3; id++) {
            seed(7, 8, id);
        }
        Configuration conf =
                CLUSTER.getClientConfig()
                        .set(ConfigOptions.CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES, 2);
        try (Connection connection = ConnectionFactory.createConnection(conf);
                Table table = connection.getTable(path)) {
            Lookuper reader = table.newLookup().lookupBy("n", "v").createLookuper();
            assertThatThrownBy(() -> reader.lookup(key).get())
                    .hasCauseInstanceOf(LookupLimitExceededException.class);
        }
    }

    private void seed(Object... fields) throws Exception {
        TableInfo info = replica.getTableInfo();
        byte[] key =
                KeyEncoder.ofIndexKeyEncoder(info.getRowType(), info.getPhysicalPrimaryKeys())
                        .encodeKey(row(fields));
        replica.getKvTablet()
                .putAsLeader(
                        KvRecordBatchFactory.of((short) info.getSchemaId())
                                .ofRecords(
                                        KvRecordFactory.of(info.getRowType())
                                                .ofRecord(key, fields)),
                        null);
        long end = replica.getLogTablet().localLogEndOffset();
        replica.getLogTablet().maybeIncrementHighWatermark(new LogOffsetMetadata(end));
        flushAndWait(replica.getKvTablet(), end);
    }
}
