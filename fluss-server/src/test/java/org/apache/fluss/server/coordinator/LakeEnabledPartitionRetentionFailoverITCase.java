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

package org.apache.fluss.server.coordinator;

import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.PartitionFrozenException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.messages.CommitLakeTableSnapshotRequest;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.testutils.RpcMessageTestUtils;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.lake.LakeTableHelper;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.utils.json.TableBucketOffsets;

import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests recovery of an expired partition across coordinator and bucket leader failover. */
class LakeEnabledPartitionRetentionFailoverITCase {

    private static final DateTimeFormatter PARTITION_FORMAT =
            DateTimeFormatter.ofPattern("yyyyMMddHH");

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(2)
                    .setClusterConf(clusterConfiguration())
                    .build();

    private final TestTableNames tableNames = new TestTableNames();

    @ParameterizedTest(name = "{0} failover")
    @EnumSource(FailoverTarget.class)
    void testFrozenPartitionIsDeletedAfterFailoverAndTiering(FailoverTarget target)
            throws Exception {
        TablePath tablePath = tableNames.tablePath("partition_retention_recovery", "log_table");
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA)
                        .distributedBy(1)
                        .partitionedBy("b")
                        .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 2)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_KEY, "b")
                        .property(
                                ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT,
                                AutoPartitionTimeUnit.HOUR)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_TIMEZONE, "UTC")
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE, 0)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION, 24)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .build();
        long tableId =
                RpcMessageTestUtils.createTable(
                        FLUSS_CLUSTER_EXTENSION, tablePath, tableDescriptor);

        String expiredPartition =
                PARTITION_FORMAT.format(ZonedDateTime.now(ZoneOffset.UTC).minusHours(2));
        long partitionId =
                RpcMessageTestUtils.createPartition(
                        FLUSS_CLUSTER_EXTENSION,
                        tablePath,
                        new PartitionSpec(Collections.singletonMap("b", expiredPartition)),
                        false);
        TableBucket tableBucket = new TableBucket(tableId, partitionId, 0);
        ZooKeeperClient zooKeeperClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        int oldLeader =
                waitValue(
                                () ->
                                        zooKeeperClient
                                                .getLeaderAndIsr(tableBucket)
                                                .filter(role -> role.isr().size() == 2),
                                Duration.ofMinutes(3),
                                "Both replicas did not join the ISR")
                        .leader();
        Replica leaderReplica = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tableBucket);
        leaderReplica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        long frozenOffset = leaderReplica.getLogTablet().localLogEndOffset();
        assertThat(frozenOffset).isPositive();
        waitUntil(
                () -> leaderReplica.getLogTablet().getHighWatermark() == frozenOffset,
                Duration.ofSeconds(30),
                "Partition high watermark did not reach its log end offset");

        CoordinatorGateway coordinatorGateway = FLUSS_CLUSTER_EXTENSION.newCoordinatorClient();
        setRetention(coordinatorGateway, tablePath, 0);

        PartitionRegistration frozenRegistration =
                waitValue(
                        () ->
                                zooKeeperClient
                                        .getPartition(tablePath, expiredPartition)
                                        .filter(PartitionRegistration::isFrozen),
                        Duration.ofMinutes(3),
                        "Expired partition was not frozen");
        assertThat(frozenRegistration.getPartitionId()).isEqualTo(partitionId);
        retry(
                Duration.ofSeconds(30),
                () ->
                        assertThatThrownBy(
                                        () ->
                                                leaderReplica.appendRecordsToLeader(
                                                        MemoryLogRecords.EMPTY, 1))
                                .isInstanceOf(PartitionFrozenException.class));
        commitLakeSnapshot(tablePath, tableBucket, 1L, frozenOffset - 1);

        // Disable retention for this table so a later scan cannot resubmit the expired partition.
        // After a coordinator restart, a scan could create a new drop task and make the test pass
        // even if startup failed to recover the frozen partition from ZooKeeper. After a tablet
        // server failover, the running coordinator must finish the drop it already tracks.
        setRetention(coordinatorGateway, tablePath, -1);
        if (target == FailoverTarget.COORDINATOR) {
            FLUSS_CLUSTER_EXTENSION.stopCoordinatorServer();
            FLUSS_CLUSTER_EXTENSION.startCoordinatorServer();
        } else {
            FLUSS_CLUSTER_EXTENSION.stopTabletServer(oldLeader);
        }
        try {
            Replica activeLeader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tableBucket);
            assertThatThrownBy(() -> activeLeader.appendRecordsToLeader(MemoryLogRecords.EMPTY, 1))
                    .isInstanceOf(PartitionFrozenException.class);
            assertThat(zooKeeperClient.getPartition(tablePath, expiredPartition)).isPresent();

            commitLakeSnapshot(tablePath, tableBucket, 2L, frozenOffset);
            waitUntil(
                    () -> !zooKeeperClient.getPartition(tablePath, expiredPartition).isPresent(),
                    Duration.ofMinutes(3),
                    "Retention did not delete the fully tiered partition after failover");
        } finally {
            if (target == FailoverTarget.TABLET_SERVER) {
                FLUSS_CLUSTER_EXTENSION.startTabletServer(oldLeader);
            }
        }
    }

    private static Configuration clusterConfiguration() {
        Configuration configuration = new Configuration();
        configuration.set(ConfigOptions.DATALAKE_FORMAT, DataLakeFormat.PAIMON);
        configuration.set(ConfigOptions.AUTO_PARTITION_CHECK_INTERVAL, Duration.ofMillis(500));
        return configuration;
    }

    private static void setRetention(
            CoordinatorGateway coordinator, TablePath tablePath, int retention) throws Exception {
        coordinator
                .alterTable(
                        RpcMessageTestUtils.newAlterTableRequest(
                                tablePath,
                                Collections.singletonMap(
                                        ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION.key(),
                                        Integer.toString(retention)),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                false))
                .get();
    }

    private static void commitLakeSnapshot(
            TablePath tablePath, TableBucket bucket, long snapshotId, long logEndOffset)
            throws Exception {
        long tableId = bucket.getTableId();
        ZooKeeperClient zk = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        FsPath offsetsFile =
                new LakeTableHelper(zk)
                        .storeLakeTableOffsetsFile(
                                zk.getTable(tablePath).get().remoteDataDir,
                                tablePath,
                                new TableBucketOffsets(
                                        tableId, Collections.singletonMap(bucket, logEndOffset)));
        CommitLakeTableSnapshotRequest request = new CommitLakeTableSnapshotRequest();
        request.addLakeTableSnapshotMetadata()
                .setTableId(tableId)
                .setSnapshotId(snapshotId)
                .setTieredBucketOffsetsFilePath(offsetsFile.toString());
        request.addTablesReq()
                .setTableId(tableId)
                .setSnapshotId(snapshotId)
                .addBucketsReq()
                .setPartitionId(bucket.getPartitionId())
                .setBucketId(bucket.getBucket())
                .setLogEndOffset(logEndOffset);
        assertThat(
                        FLUSS_CLUSTER_EXTENSION
                                .newCoordinatorClient()
                                .commitLakeTableSnapshot(request)
                                .get()
                                .getTableRespsList())
                .singleElement()
                .satisfies(response -> assertThat(response.hasErrorCode()).isFalse());
    }

    private enum FailoverTarget {
        COORDINATOR,
        TABLET_SERVER
    }
}
