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

package org.apache.fluss.server.replica;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.server.TabletManagerBase;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.kv.KvFlushScheduler;
import org.apache.fluss.server.kv.KvMutation;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.kv.TestingHoldableKvFlushScheduler;
import org.apache.fluss.server.log.LogOffsetMetadata;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.testutils.DataTestUtils;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;

/** Recovery of mixed internal KV namespaces through persisted WAL and snapshots. */
class NamespacedKvRecoveryTest extends ReplicaTestBase {
    private TestingHoldableKvFlushScheduler flushScheduler;

    @Override
    protected Configuration getServerConf() {
        Configuration config = super.getServerConf();
        config.set(ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION, Duration.ofSeconds(1));
        return config;
    }

    @Override
    protected KvFlushScheduler createTestKvFlushScheduler(Configuration config) {
        flushScheduler = new TestingHoldableKvFlushScheduler(config);
        return flushScheduler;
    }

    private NotifyLeaderAndIsrData roleData(int epoch) {
        return new NotifyLeaderAndIsrData(
                DATA1_PHYSICAL_TABLE_PATH_PK,
                new TableBucket(DATA1_TABLE_ID_PK, 1),
                Collections.singletonList(TABLET_SERVER_ID),
                new LeaderAndIsr(
                        TABLET_SERVER_ID,
                        epoch,
                        Collections.singletonList(TABLET_SERVER_ID),
                        Collections.emptyList(),
                        INITIAL_COORDINATOR_EPOCH,
                        epoch),
                3,
                0L);
    }

    private void makeKvReplicaAsLeader(Replica replica) throws Exception {
        makeKvReplicaAsLeader(replica, INITIAL_LEADER_EPOCH);
    }

    private void makeKvReplicaAsLeader(Replica replica, int epoch) throws Exception {
        replica.makeLeader(roleData(epoch));
    }

    private void makeKvReplicaAsFollower(Replica replica, int epoch) {
        replica.makeFollower(roleData(epoch));
    }

    @Test
    void testNamespacedWalRecovery(@TempDir File snapshotDir) throws Exception {
        verifyNamespacedRecovery(snapshotDir, false, false, false);
    }

    @Test
    void testNamespacedSnapshotAndTailRecovery(@TempDir File snapshotDir) throws Exception {
        verifyNamespacedRecovery(snapshotDir, true, false, false);
    }

    @Test
    void testNamespacedRemoteRecovery(@TempDir File snapshotDir) throws Exception {
        verifyNamespacedRecovery(snapshotDir, true, true, false);
    }

    @Test
    void testNamespacedUncommittedTailRecovery(@TempDir File snapshotDir) throws Exception {
        verifyNamespacedRecovery(snapshotDir, true, false, true);
    }

    @ParameterizedTest
    @ValueSource(strings = {"wal", "snapshot", "remote", "uncommitted"})
    void testKeyExcludedRecovery(String source, @TempDir File snapshotDir) throws Exception {
        verifyNamespacedRecovery(
                snapshotDir,
                !source.equals("wal"),
                source.equals("remote"),
                source.equals("uncommitted"),
                KvValueEncoding.KEY_EXCLUDED);
    }

    private void verifyNamespacedRecovery(
            File snapshotDir, boolean snapshot, boolean remote, boolean pending) throws Exception {
        verifyNamespacedRecovery(snapshotDir, snapshot, remote, pending, KvValueEncoding.FULL_ROW);
    }

    private void verifyNamespacedRecovery(
            File snapshotDir,
            boolean snapshot,
            boolean remote,
            boolean pending,
            KvValueEncoding encoding)
            throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_KV_KEY_LAYOUT.key(), "NAMESPACED");
        properties.put(ConfigOptions.TABLE_KV_VALUE_ENCODING.key(), encoding.name());
        properties.put(ConfigOptions.TABLE_LOG_FORMAT.key(), "COMPACTED");
        properties.put(ConfigOptions.TABLE_TIERED_LOG_LOCAL_SEGMENTS.key(), "1");
        registerTableInZkClient(
                DATA1_TABLE_PATH_PK,
                DATA1_SCHEMA_PK,
                DATA1_TABLE_ID_PK,
                Collections.singletonList("a"),
                properties);
        TableInfo info = TabletManagerBase.getTableInfo(zkClient, DATA1_TABLE_PATH_PK);
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID_PK, 1);
        TestSnapshotContext context = new TestSnapshotContext(snapshotDir.getPath());
        Replica replica = makeReplica(DATA1_PHYSICAL_TABLE_PATH_PK, bucket, true, context, info);
        makeKvReplicaAsLeader(replica);
        KvNamespace data = KvNamespace.DATA;
        KvNamespace progress = KvNamespace.INDEX_PROGRESS;
        RowType dataType = DATA1_SCHEMA_PK.getRowType();
        replica.getKvTablet()
                .putInternalAsLeader(
                        Arrays.asList(
                                new KvMutation(
                                        data,
                                        ChangeType.INSERT,
                                        DataTestUtils.compactedRow(
                                                dataType, new Object[] {1, "old"})),
                                new KvMutation(
                                        progress,
                                        ChangeType.INSERT,
                                        DataTestUtils.compactedRow(
                                                progress.schema().getRowType(),
                                                new Object[] {1, 10L}))));
        replica.getLogTablet()
                .maybeIncrementHighWatermark(new LogOffsetMetadata(replica.getLocalLogEndOffset()));
        flushAndWait(replica.getKvTablet(), replica.getLocalLogEndOffset());
        if (snapshot) {
            context.scheduledExecutorService.triggerAllNonPeriodicTasks();
            context.testKvSnapshotStore.waitUntilSnapshotComplete(bucket, 0);
        }
        replica.getKvTablet()
                .putInternalAsLeader(
                        Arrays.asList(
                                new KvMutation(
                                        data,
                                        ChangeType.DELETE,
                                        DataTestUtils.compactedRow(
                                                dataType, new Object[] {1, null})),
                                new KvMutation(
                                        data,
                                        ChangeType.INSERT,
                                        DataTestUtils.compactedRow(
                                                dataType, new Object[] {2, "new"})),
                                new KvMutation(
                                        progress,
                                        ChangeType.UPDATE_AFTER,
                                        DataTestUtils.compactedRow(
                                                progress.schema().getRowType(),
                                                new Object[] {1, 20L}))));
        replica.getLogTablet()
                .maybeIncrementHighWatermark(new LogOffsetMetadata(replica.getLocalLogEndOffset()));
        if (remote) {
            LogTablet log = replica.getLogTablet();
            log.roll(Optional.empty());
            remoteLogManager.registerReplica(replica);
            remoteLogManager.startLogTiering(replica);
            remoteLogTaskScheduler.triggerPeriodicScheduledTasks();
            List<RemoteLogSegment> segments =
                    remoteLogManager.relevantRemoteLogSegments(bucket, 0L);
            assertThat(segments).isNotEmpty();
            long remoteEnd = segments.get(segments.size() - 1).remoteLogEndOffset();
            log.updateMinRetainOffset(remoteEnd);
            log.updateRemoteLogOffsets(0L, remoteEnd, remoteEnd);
            assertThat(log.localLogStartOffset()).isGreaterThan(2L);
        }
        if (pending) {
            flushScheduler.holdFlushes();
            replica.getKvTablet()
                    .putInternalAsLeader(
                            Arrays.asList(
                                    new KvMutation(data, ChangeType.DELETE, GenericRow.of(2, null)),
                                    new KvMutation(
                                            data,
                                            ChangeType.INSERT,
                                            GenericRow.of(
                                                    3,
                                                    org.apache.fluss.row.BinaryString.fromString(
                                                            "pending"))),
                                    new KvMutation(
                                            progress,
                                            ChangeType.UPDATE_AFTER,
                                            GenericRow.of(1, 30L))));
        }
        makeKvReplicaAsFollower(replica, 1);
        makeKvReplicaAsLeader(replica, 2);
        KvTablet tablet = replica.getKvTablet();
        assertThat(tablet.limitScan(10)).hasSize(1);
        assertThat(tablet.getRocksDBKv().limitScan(10)).hasSize(2);
        assertThat(tablet.getRowCount()).isEqualTo(1);
        KeyEncoder keys =
                KeyEncoder.ofPrimaryKeyEncoder(
                        dataType,
                        info.getPhysicalPrimaryKeys(),
                        info.getTableConfig(),
                        info.isDefaultBucketKey());
        byte[] oldKey =
                keys.encodeKey(DataTestUtils.compactedRow(dataType, new Object[] {1, null}));
        byte[] newKey =
                keys.encodeKey(DataTestUtils.compactedRow(dataType, new Object[] {2, null}));
        assertThat(tablet.multiGet(Arrays.asList(oldKey, newKey)).get(0)).isNull();
        assertThat(tablet.multiGet(Arrays.asList(oldKey, newKey)).get(1)).isNotNull();
        byte[] stored =
                tablet.lookupInternal(
                                progress,
                                DataTestUtils.compactedRow(
                                        progress.schema().getRowType(), new Object[] {1, 0L}))
                        .value();
        byte offset = (byte) (pending ? 30 : 20);
        assertThat(stored)
                .isEqualTo(
                        encoding == KvValueEncoding.KEY_EXCLUDED
                                ? new byte[] {0, 0, 0, offset}
                                : new byte[] {0, 0, 0, 1, offset});
        BinaryValue currentData =
                new ValueDecoder(info, new TestingSchemaGetter(info.getSchemaId(), DATA1_SCHEMA_PK))
                        .decodeValue(
                                keys.encodeKey(GenericRow.of(pending ? 3 : 2, null)),
                                tablet.lookupInternal(data, GenericRow.of(pending ? 3 : 2, null))
                                        .value());
        assertThat(currentData.row.getString(1).toString()).isEqualTo(pending ? "pending" : "new");
        if (pending) {
            assertThat(tablet.lookupInternal(data, GenericRow.of(2, null)).isDeleted()).isTrue();
            assertThat(tablet.lookupInternal(data, GenericRow.of(3, null)).isPresent()).isTrue();
            assertThat(tablet.getFlushedLogOffset()).isLessThan(replica.getLocalLogEndOffset());
            tablet.requestFlush(replica.getLocalLogEndOffset(), NOPErrorHandler.INSTANCE);
            flushScheduler.runHeldFlushes();
            assertThat(tablet.getRowCount()).isEqualTo(1);
            assertThat(tablet.getFlushedLogOffset()).isEqualTo(replica.getLocalLogEndOffset());
        }
    }
}
