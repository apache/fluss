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

package org.apache.fluss.client.table;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.writer.AppendResult;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.remote.RemoteLogManifest;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.messages.LimitScanRequest;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.kv.rocksdb.RocksDBKv;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.remote.RemoteLogManager;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.tablet.TabletServer;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.clock.ManualClock;

import io.github.fluss_contrib.rocksdb.RocksIterator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Deduplication keys survive remote log expiration and snapshot-based failover. */
class DedupRetentionAndTtlITCase {
    private final TestTableNames tableNames = new TestTableNames();
    private static final ManualClock CLOCK = new ManualClock(System.currentTimeMillis());

    @RegisterExtension
    static final FlussClusterExtension CLUSTER =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(3)
                    .setClusterConf(configuration())
                    .setClock(CLOCK)
                    .build();

    private static Configuration configuration() {
        Configuration conf = new Configuration();
        conf.setInt(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 3);
        conf.set(ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION, Duration.ofMillis(100));
        conf.set(ConfigOptions.LOG_RETENTION_CHECK_INTERVAL, Duration.ofHours(1));
        conf.set(ConfigOptions.KV_SNAPSHOT_INTERVAL, Duration.ofDays(1));
        return conf;
    }

    private static Connection connection;
    private static Admin admin;

    @BeforeAll
    static void connect() throws Exception {
        connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
        admin = connection.getAdmin();
    }

    @AfterAll
    static void disconnect() throws Exception {
        IOUtils.closeAll(admin, connection);
    }

    @Test
    void testLogScannerFindsRemoteRowBehindEmptyLocalBatch() throws Exception {
        TablePath path = tableNames.tablePath("dedup_remote_limit", "events");
        TableBucket bucket =
                createDedupTable(
                        path,
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("id", DataTypes.INT().copy(false))
                                                .build())
                                .property(ConfigOptions.TABLE_LOG_TTL, Duration.ofHours(1))
                                .property(ConfigOptions.TABLE_LOG_LOCAL_TTL, Duration.ofMillis(1)));
        CLUSTER.waitUntilAllReplicaReady(bucket);
        LogTablet log = CLUSTER.waitAndGetLeaderReplica(bucket).getLogTablet();
        try (Table table = connection.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            append(writer, GenericRow.of(42));
            log.roll(Optional.empty());
            append(writer, GenericRow.of(42));
            CLUSTER.triggerAndWaitSnapshot(bucket);
            CLOCK.advanceTime(Duration.ofSeconds(1));
            waitUntil(
                    () -> {
                        log.deleteExpiredSegments();
                        return log.localLogStartOffset() == 1L;
                    },
                    Duration.ofSeconds(30),
                    "The retained row must be available only in remote storage");
            assertThat(log.getHighWatermark()).isEqualTo(2L);
            int leaderId = CLUSTER.waitAndGetLeader(bucket);
            ServerNode leader =
                    CLUSTER.getTabletServerNodes().stream()
                            .filter(node -> node.id() == leaderId)
                            .findFirst()
                            .get();
            try (RpcClient rpc =
                    RpcClient.create(
                            CLUSTER.getClientConfig(), TestingClientMetricGroup.newInstance())) {
                LimitScanRequest request =
                        new LimitScanRequest()
                                .setTableId(bucket.getTableId())
                                .setBucketId(bucket.getBucket())
                                .setLimit(1);
                assertThatThrownBy(
                                () ->
                                        rpc.sendRequest(leader, ApiKeys.LIMIT_SCAN, request)
                                                .get(30, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(InvalidTableException.class);
            }
            List<Integer> ids =
                    pollThrough(table, bucket, 0L, 2L).stream()
                            .map(row -> row.getInt(0))
                            .collect(Collectors.toList());
            assertThat(ids).containsExactly(42);
        }
    }

    @Test
    void testLocalCleanupWaitsForSnapshotAndKeepsKeysAfterFailover() throws Exception {
        TablePath path = tableNames.tablePath("dedup_remote_retention", "events");
        TableBucket bucket =
                createDedupTable(
                        path,
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("id", DataTypes.INT().copy(false))
                                                .column("payload", DataTypes.STRING())
                                                .build())
                                .property(ConfigOptions.TABLE_LOG_TTL, Duration.ofSeconds(1))
                                .property(ConfigOptions.TABLE_LOG_LOCAL_TTL, Duration.ofMillis(1)));
        CLUSTER.waitUntilAllReplicaReady(bucket);
        int originalLeader = CLUSTER.waitAndGetLeader(bucket);
        Replica replica = CLUSTER.waitAndGetLeaderReplica(bucket);
        LogTablet log = replica.getLogTablet();
        RemoteLogManager remote =
                CLUSTER.getTabletServerById(originalLeader)
                        .getReplicaManager()
                        .getRemoteLogManager();
        FsPath directory =
                FlussPaths.remoteLogTabletDir(
                        FlussPaths.remoteLogDir(replica.getRemoteDataDir()),
                        PhysicalTablePath.of(path),
                        bucket);
        try (Table table = connection.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            append(writer, row(1, "first"));
            log.roll(Optional.empty());
            waitForCopy(remote, bucket, 1L);
            RemoteLogSegment first =
                    committedManifest(remote, bucket).getRemoteLogSegmentList().get(0);

            CLOCK.advanceTime(Duration.ofSeconds(2));
            append(writer, row(2, "second"));
            log.roll(Optional.empty());
            // Publishing this segment also completes a TTL pass after the first expired.
            waitForCopy(remote, bucket, 2L);
            RemoteLogSegment second =
                    committedManifest(remote, bucket).getRemoteLogSegmentList().stream()
                            .filter(segment -> segment.logicalStartOffset() == 1L)
                            .findFirst()
                            .orElseThrow(AssertionError::new);
            FsPath firstFile =
                    FlussPaths.remoteLogSegmentDir(directory, first.remoteLogSegmentId());
            FsPath secondFile =
                    FlussPaths.remoteLogSegmentDir(directory, second.remoteLogSegmentId());
            log.deleteExpiredSegments();
            assertThat(log.localLogStartOffset()).isZero();
            assertThat(log.getMinRetainOffset()).isZero();

            CompletedSnapshot snapshot = CLUSTER.triggerAndWaitSnapshot(bucket);
            assertThat(snapshot.getLogOffset()).isEqualTo(2L);
            waitUntil(
                    () -> log.getMinRetainOffset() == 2L,
                    Duration.ofSeconds(10),
                    "minRetainOffset must advance after snapshot");
            CLOCK.advanceTime(Duration.ofSeconds(2));
            waitUntil(
                    () -> {
                        if (!remote.remoteLogTablet(bucket)
                                        .currentManifest()
                                        .getRemoteLogSegmentList()
                                        .isEmpty()
                                || !committedManifest(remote, bucket)
                                        .getRemoteLogSegmentList()
                                        .isEmpty()) {
                            return false;
                        }
                        return !firstFile.getFileSystem().exists(firstFile)
                                && !secondFile.getFileSystem().exists(secondFile);
                    },
                    Duration.ofSeconds(30),
                    "Remote files must expire");
            waitUntil(
                    () -> {
                        for (TabletServer server : CLUSTER.getTabletServers()) {
                            LogTablet local =
                                    server.getReplicaManager()
                                            .getReplicaOrException(bucket)
                                            .getLogTablet();
                            local.deleteExpiredSegments();
                            if (local.localLogStartOffset() != 2L) {
                                return false;
                            }
                        }
                        return true;
                    },
                    Duration.ofSeconds(30),
                    "Every replica must discard the original WAL prefix");

            CLUSTER.stopTabletServer(originalLeader);
            try (Connection fresh = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                    Table recovered = fresh.getTable(path)) {
                assertThat(CLUSTER.waitAndGetLeader(bucket)).isNotEqualTo(originalLeader);
                LogTablet successor = CLUSTER.waitAndGetLeaderReplica(bucket).getLogTablet();
                long startOffset = successor.localLogEndOffset();
                assertThat(startOffset).isEqualTo(2L);
                AppendWriter next = recovered.newAppend().createWriter();
                append(next, row(1, "replacement"));
                append(next, row(2, "replacement"));
                append(next, row(3, "new"));
                long endOffset = successor.localLogEndOffset();
                assertThat(endOffset).isEqualTo(startOffset + 3L);
                List<String> rows =
                        pollThrough(recovered, bucket, startOffset, endOffset).stream()
                                .map(row -> row.getInt(0) + ":" + row.getString(1))
                                .collect(Collectors.toList());
                assertThat(rows).containsExactly("3:new");
            } finally {
                CLUSTER.startTabletServer(originalLeader);
            }
        }
    }

    private RemoteLogManifest committedManifest(RemoteLogManager remote, TableBucket bucket)
            throws Exception {
        return remote.getRemoteLogStorage()
                .readRemoteLogManifestSnapshot(
                        CLUSTER.getZooKeeperClient()
                                .getRemoteLogManifestHandle(bucket)
                                .get()
                                .getRemoteLogManifestPath());
    }

    @Test
    void testKeyExpiryDoesNotRefreshOnDuplicatesOrFailover() throws Exception {
        TablePath path = tableNames.tablePath("dedup_ttl", "events");
        TableBucket bucket =
                createDedupTable(
                        path,
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("id", DataTypes.STRING().copy(false))
                                                .column("payload", DataTypes.STRING())
                                                .build())
                                .property(ConfigOptions.TABLE_DEDUP_TTL, Duration.ofHours(1)));
        CLUSTER.waitUntilAllReplicaReady(bucket);
        try (Table table = connection.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            long commitTimestamp = CLOCK.milliseconds();
            append(writer, row("aa-origin", "seed"));
            CLOCK.advanceTime(Duration.ofMinutes(-10));
            try {
                append(writer, row("zz-key-0001", "first"));
            } finally {
                CLOCK.advanceTime(Duration.ofMinutes(10));
            }
            CLOCK.advanceTime(Duration.ofMinutes(30));
            append(writer, row("zz-key-0001", "duplicate"));
            CLUSTER.triggerAndWaitSnapshot(path);
            KvTablet tablet = CLUSTER.waitAndGetLeaderReplica(bucket).getKvTablet();
            RocksDBKv state = tablet.getRocksDBKv();
            List<Long> markerTimestamps = new ArrayList<>();
            try (RocksIterator keys =
                    state.getDb().newIterator(state.getDefaultColumnFamilyHandle())) {
                for (keys.seekToFirst(); keys.isValid(); keys.next()) {
                    markerTimestamps.add(
                            tablet.getKvValueLayout()
                                    .readValueTag(MemorySegment.wrap(keys.value())));
                }
                keys.status();
            }
            assertThat(markerTimestamps).containsExactly(commitTimestamp, commitTimestamp);
            append(writer, row("zz-key-0002", "wal"));

            CLOCK.advanceTime(Duration.ofMinutes(40));
            int oldLeader = CLUSTER.waitAndGetLeader(bucket);
            CLUSTER.stopTabletServer(oldLeader);
            try (Connection recoveredConnection =
                            ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                    Table recovered = recoveredConnection.getTable(path)) {
                CLUSTER.waitAndGetLeaderReplica(bucket);
                AppendWriter next = recovered.newAppend().createWriter();
                compactAfterFreshKeys(next, path, bucket, 0);
                append(next, row("zz-key-0001", "first-again"));
                append(next, row("zz-key-0002", "duplicate-after-failover"));

                CLOCK.advanceTime(Duration.ofMinutes(30));
                compactAfterFreshKeys(next, path, bucket, 1001);
                append(next, row("zz-key-0001", "duplicate-after-compaction"));
                append(next, row("zz-key-0002", "wal-again"));

                long end =
                        CLUSTER.waitAndGetLeaderReplica(bucket).getLogTablet().localLogEndOffset();
                List<String> payloads =
                        pollThrough(recovered, bucket, 0L, end).stream()
                                .filter(row -> row.getString(0).toString().startsWith("zz-"))
                                .map(row -> row.getString(1).toString())
                                .collect(Collectors.toList());
                assertThat(payloads).containsExactly("first", "wal", "first-again", "wal-again");
            } finally {
                CLUSTER.startTabletServer(oldLeader);
            }
        }
    }

    private static void compactAfterFreshKeys(
            AppendWriter writer, TablePath path, TableBucket bucket, int firstKey)
            throws Exception {
        // Cross the native filter's 1000-entry clock refresh before visiting the target keys.
        List<CompletableFuture<AppendResult>> appends = new ArrayList<>();
        for (int i = firstKey; i < firstKey + 1001; i++) {
            appends.add(writer.append(row(String.format(Locale.ROOT, "aa-key-%04d", i), "fresh")));
        }
        writer.flush();
        for (CompletableFuture<AppendResult> append : appends) {
            append.get(30, TimeUnit.SECONDS);
        }
        CLUSTER.triggerAndWaitSnapshot(path);
        CLUSTER.waitAndGetLeaderReplica(bucket).getKvTablet().getRocksDBKv().getDb().compactRange();
    }

    private static TableBucket createDedupTable(TablePath path, TableDescriptor.Builder descriptor)
            throws Exception {
        admin.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
        admin.createTable(
                        path,
                        descriptor
                                .property(ConfigOptions.TABLE_DEDUP_KEYS, "id")
                                .distributedBy(1)
                                .build(),
                        false)
                .get();
        return new TableBucket(admin.getTableInfo(path).get().getTableId(), 0);
    }

    private static List<InternalRow> pollThrough(
            Table table, TableBucket bucket, long start, long end) throws Exception {
        try (LogScanner scanner = table.newScan().createLogScanner()) {
            scanner.subscribe(0, start);
            return DedupLogTableITCase.pollThrough(scanner, bucket, end).stream()
                    .map(LogRecord::getRow)
                    .collect(Collectors.toList());
        }
    }

    private static void append(AppendWriter writer, GenericRow row) throws Exception {
        writer.append(row).get(30, TimeUnit.SECONDS);
    }

    private static void waitForCopy(RemoteLogManager remote, TableBucket bucket, long end)
            throws Exception {
        waitUntil(
                () ->
                        remote.remoteLogTablet(bucket).currentManifest().getHighestCopiedEndOffset()
                                >= end,
                Duration.ofSeconds(30),
                "Remote copy must reach " + end);
    }
}
