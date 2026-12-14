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
import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LookupLimitExceededException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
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

import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;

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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testIndexLookup(boolean partitioned) throws Exception {
        TablePath path = new TestTableNames().tablePath("test_db", "orders");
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
        Schema schema = builder.index("idx", "v", "n").build();
        BucketAssignment leader = BucketAssignment.of(0);
        TableAssignment buckets = TableAssignment.builder().add(0, leader).add(1, leader).build();
        CLUSTER.getMetadataManager()
                .createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true);
        long tableId =
                CLUSTER.getMetadataManager()
                        .createTableWithIndexes(
                                path,
                                CLUSTER.getRemoteDataDir(),
                                descriptor.schema(schema).build().withReplicationFactor(1),
                                partitioned ? null : buckets,
                                Collections.singletonMap("idx", buckets),
                                ZkVersion.MATCH_ANY_VERSION.getVersion(),
                                false);
        long index =
                CLUSTER.getZooKeeperClient()
                        .getIndexRegistrations(path, schema)
                        .get("idx")
                        .getIndexTableId();
        PartitionSpec spec = new PartitionSpec(Collections.singletonMap("pt", "p"));
        long partition = partitioned ? createPartition(CLUSTER, path, spec, false) : 0;
        if (partitioned) {
            CLUSTER.waitUntilTablePartitionReady(tableId, partition);
        } else {
            CLUSTER.waitUntilTableReady(path);
        }
        byte[] prefix =
                KeyEncoder.ofIndexKeyEncoder(schema.getRowType(), Arrays.asList("v", "n"))
                        .encodeKey(row(1, 7, 8));
        Replica replica =
                CLUSTER.waitAndGetLeaderReplica(
                        new TableBucket(index, FlussBucketingFunction.bucketForRowKey(prefix, 2)));
        Configuration conf =
                CLUSTER.getClientConfig()
                        .set(ConfigOptions.CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES, 1);
        try (Connection connection = ConnectionFactory.createConnection(conf);
                Table table = connection.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            GenericRow main = partitioned ? row(1, 7, 8, "p") : row(1, 7, 8);
            writer.upsert(main).get();
            seed(
                    replica,
                    partitioned ? new Object[] {7, 8, partition, 1, "p"} : new Object[] {7, 8, 1});
            Lookup lookup = table.newLookup().lookupBy(Arrays.asList("n", "v"));
            Lookuper reader = lookup.createLookuper();
            GenericRow key = row(8, 7);
            assertThat(reader.lookup(key).get().getSingletonRow().getInt(0)).isOne();
            ((FlussConnection) connection).getMetadataUpdater().invalidateIndexRoutes(index);
            TypedLookuper<IndexKey> typed = lookup.createTypedLookuper(IndexKey.class);
            assertThat(typed.lookup(new IndexKey()).get().getRowList()).hasSize(1);
            if (partitioned) {
                connection.getAdmin().dropPartition(path, spec, false).get();
                long next = createPartition(CLUSTER, path, spec, false);
                CLUSTER.waitUntilTablePartitionReady(tableId, next);
                try (Connection fresh = ConnectionFactory.createConnection(conf);
                        Table recreated = fresh.getTable(path)) {
                    recreated.newUpsert().createWriter().upsert(main).get();
                }
                seed(replica, 7, 8, next, 1, "p");
                retry(
                        Duration.ofSeconds(30),
                        () -> assertThat(reader.lookup(key).get().getRowList()).hasSize(1));
            } else {
                assertThat(reader.lookup(row(8, null)).get().getRowList()).isEmpty();
                writer.upsert(row(1, 9, 8)).get();
                assertThat(reader.lookup(key).get().getRowList()).isEmpty();
                writer.delete(main).get();
                assertThat(reader.lookup(key).get().getRowList()).isEmpty();
                seed(replica, 7, 8, 2);
                assertThatThrownBy(() -> reader.lookup(key).get())
                        .hasCauseInstanceOf(LookupLimitExceededException.class);
            }
            connection.getAdmin().dropTable(path, false).get();
            ((FlussConnection) connection).getMetadataUpdater().invalidateIndexRoutes(index);
            assertThatThrownBy(() -> reader.lookup(key).get())
                    .hasCauseInstanceOf(TableNotExistException.class);
        }
    }

    private static void seed(Replica replica, Object... fields) throws Exception {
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
