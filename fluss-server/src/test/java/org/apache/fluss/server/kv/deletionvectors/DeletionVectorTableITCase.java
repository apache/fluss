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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordBatchFactory;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordFactory;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.PutKvResponse;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.testutils.TestTableNames;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.server.testutils.KvTestUtils.assertLookupResponse;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newLookupRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newPutKvRequest;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the leaders of a table with deletion vectors. Values keep their version offsets through a
 * KV snapshot and a leader change, a new leader's changes name the superseded versions taken from
 * the restored values, and lookups return the plain values.
 */
class DeletionVectorTableITCase {

    @RegisterExtension
    static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(3)
                    .setClusterConf(
                            new Configuration()
                                    .set(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 3)
                                    // KV snapshots are taken by the test only
                                    .set(ConfigOptions.KV_SNAPSHOT_INTERVAL, Duration.ofHours(1))
                                    .set(
                                            ConfigOptions.LOG_REPLICA_MAX_LAG_TIME,
                                            Duration.ofSeconds(5)))
                    .build();

    // the test writes keys k1 to k4
    private static final int KEYS = 4;

    private final TestTableNames tableNames = new TestTableNames();
    // encodes keys the way the table does; the log replay on a new leader relies on it
    private KeyEncoder keyEncoder;

    @Test
    void testVersionOffsetsSurviveALeaderChange() throws Exception {
        TableBucket tb = new TableBucket(createTable(tableNames.tablePath("dv_db", "dv")), 0);
        long tableId = tb.getTableId();
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(tb);
        int leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(tb);
        TabletServerGateway gateway = FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(leader);
        TableInfo tableInfo = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tb).getTableInfo();
        keyEncoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        tableInfo.getRowType(),
                        tableInfo.getPhysicalPrimaryKeys(),
                        tableInfo.getTableConfig(),
                        tableInfo.isDefaultBucketKey());

        // k1, k2, k3 inserted at 0, 1, 2; k1 updated (-U at 3, +U at 4); k2 deleted at 5
        put(gateway, tableId, upsert(1, "a"), upsert(2, "b"), upsert(3, "c"));
        put(gateway, tableId, upsert(1, "a2"), delete(2));
        Replica replica = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tb);
        KvTablet kv = replica.getKvTablet();
        assertThat(kv.getKvValueLayout()).isSameAs(KvValueLayout.TAGGED);
        assertVersions(replica, 4L, null, 2L);
        assertThat(changes(kv))
                .containsExactly(
                        "k1@0 insert",
                        "k2@1 insert",
                        "k3@2 insert",
                        "k1@4 supersedes 0",
                        "k2@5 supersedes 1");
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tb);

        // only in the log after the snapshot: k3 updated (-U at 6, +U at 7), k4 inserted at 8
        put(gateway, tableId, upsert(3, "c2"), upsert(4, "d"));
        assertVersions(replica, 4L, null, 7L, 8L);

        FLUSS_CLUSTER_EXTENSION.stopTabletServer(leader);
        try {
            waitUntil(
                    () -> FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(tb) != leader,
                    Duration.ofMinutes(2),
                    "No new leader after stopping tablet server " + leader);
            int newLeader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(tb);
            TabletServerGateway newGateway =
                    FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(newLeader);
            Replica newReplica = leaderReplica(tb, newLeader);
            KvTablet restored = newReplica.getKvTablet();
            assertThat(restored.getKvValueLayout()).isSameAs(KvValueLayout.TAGGED);
            // the snapshot's values and the replayed log tail keep their versions
            assertVersions(newReplica, 4L, null, 7L, 8L);

            // k1's update (-U at 9, +U at 10) supersedes its version 4 from the KV snapshot.
            // k4's update (-U at 11, +U at 12) supersedes its version 8 from the replayed log.
            put(newGateway, tableId, upsert(1, "a3"), upsert(4, "d2"));
            assertThat(changes(restored))
                    .containsExactly("k1@10 supersedes 4", "k4@12 supersedes 8");
            assertVersions(newReplica, 10L, null, 7L, 12L);
            assertLookups(newGateway, tableId, "a3", null, "c2", "d2");
        } finally {
            FLUSS_CLUSTER_EXTENSION.startTabletServer(leader);
        }
    }

    /**
     * Creates a primary key table with deletion vectors in the tagged layout, bypassing the
     * validation that refuses such tables for now.
     */
    private static long createTable(TablePath path) throws Exception {
        MetadataManager manager = FLUSS_CLUSTER_EXTENSION.getMetadataManager();
        manager.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true);
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA_PK)
                        .distributedBy(1, "a")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .property(
                                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION,
                                KvValueLayout.TAGGED.version())
                        .build()
                        .withReplicationFactor(3);
        return manager.createTable(
                path,
                FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                descriptor,
                TableAssignment.builder().add(0, BucketAssignment.of(0, 1, 2)).build(),
                false);
    }

    /** Returns the leader replica of {@code tb} on {@code leader}, once its KV tablet is open. */
    private static Replica leaderReplica(TableBucket tb, int leader) {
        Replica[] replica = new Replica[1];
        waitUntil(
                () -> {
                    replica[0] = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tb);
                    return Integer.valueOf(leader).equals(replica[0].getLeaderId())
                            && replica[0].getKvTablet() != null;
                },
                Duration.ofMinutes(1),
                "The leader of " + tb + " has no KV");
        return replica[0];
    }

    /**
     * Asserts that each key's flushed value carries the expected version offset, or that the key
     * has no value.
     */
    private void assertVersions(Replica replica, @Nullable Long... versionOffsets)
            throws Exception {
        KvTablet kv = replica.getKvTablet();
        long logEnd = replica.getLocalLogEndOffset();
        waitUntil(
                () -> kv.getFlushedLogOffset() >= logEnd,
                Duration.ofMinutes(1),
                "The KV did not flush up to " + logEnd);
        for (int k = 1; k <= versionOffsets.length; k++) {
            byte[] raw = kv.getRocksDBKv().get(key(k));
            Long expected = versionOffsets[k - 1];
            if (expected == null) {
                assertThat(raw).as("k%s", k).isNull();
                continue;
            }
            assertThat(KvValueLayout.TAGGED.readValueTag(raw)).as("k%s", k).isEqualTo(expected);
        }
    }

    /**
     * Returns the changes handed over by the write path since the last call, as {@link
     * DeletionVectorsTestUtils#describe(String, KeyChange)} describes them.
     */
    private List<String> changes(KvTablet kv) {
        List<String> changes = new ArrayList<>();
        kv.getDeletionVectorManager()
                .handOff()
                .drain(
                        batch -> {
                            for (KeyChange change : batch.changes) {
                                changes.add(
                                        DeletionVectorsTestUtils.describe(
                                                "k" + keyIndex(change.getKey()), change));
                            }
                        });
        return changes;
    }

    /** Asserts that a lookup of each key returns its plain value, or nothing. */
    private void assertLookups(
            TabletServerGateway gateway, long tableId, @Nullable String... values)
            throws Exception {
        for (int k = 1; k <= values.length; k++) {
            assertLookupResponse(
                    gateway.lookup(newLookupRequest(tableId, 0, key(k))).get(),
                    values[k - 1] == null
                            ? null
                            : ValueEncoder.encodeValue(
                                    DEFAULT_SCHEMA_ID,
                                    compactedRow(DATA1_ROW_TYPE, new Object[] {k, values[k - 1]})));
        }
    }

    private byte[] key(int k) {
        return keyEncoder.encodeKey(row(k, ""));
    }

    private int keyIndex(byte[] key) {
        for (int k = 1; k <= KEYS; k++) {
            if (Arrays.equals(key(k), key)) {
                return k;
            }
        }
        throw new IllegalArgumentException("Unknown key " + Arrays.toString(key));
    }

    private KvRecord upsert(int k, String value) {
        return KvRecordFactory.of(DATA1_ROW_TYPE).ofRecord(key(k), new Object[] {k, value});
    }

    private KvRecord delete(int k) {
        return KvRecordFactory.of(DATA1_ROW_TYPE).ofRecord(key(k), null);
    }

    private static void put(TabletServerGateway gateway, long tableId, KvRecord... records)
            throws Exception {
        PutKvResponse response =
                gateway.putKv(
                                newPutKvRequest(
                                        tableId,
                                        0,
                                        -1,
                                        KvRecordBatchFactory.of(DEFAULT_SCHEMA_ID)
                                                .ofRecords(Arrays.asList(records))))
                        .get();
        assertThat(response.getBucketsRespsList().get(0).hasErrorCode()).isFalse();
    }
}
