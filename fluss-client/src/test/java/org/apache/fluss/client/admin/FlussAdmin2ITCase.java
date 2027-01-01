/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.fluss.client.admin;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.client.utils.ClientRpcMessageUtils;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.rebalance.ServerTag;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.PartitionAlreadyExistsException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.TableNotPartitionedException;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.messages.ListPartitionInfosRequest;
import org.apache.fluss.rpc.messages.ListPartitionInfosResponse;
import org.apache.fluss.rpc.messages.PbTablePath;
import org.apache.fluss.rpc.util.PredicateMessageUtils;
import org.apache.fluss.server.tablet.TabletServer;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ExceptionUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.metadata.DataLakeFormat.PAIMON;
import static org.apache.fluss.record.TestData.DATA1_PARTITIONED_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR_PK;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.PartitionUtils.partitionRowType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/**
 * Additional integration tests for {@link FlussAdmin}.
 *
 * <p>This class contains additional tests because {@link FlussAdminITCase} is close to Checkstyle's
 * 3000-line limit per file. Add new FlussAdmin integration tests here.
 */
class FlussAdmin2ITCase extends ClientToServerITCaseBase {

    private final TestTableNames tableNames = new TestTableNames();

    @Test
    void testRejectRawSequenceGroupOptions() throws Exception {
        String key = "sequence-group.g.sequence-by";
        TablePath path = tableNames.tablePath("test_db", "raw_groups");
        createTable(path, DATA1_TABLE_DESCRIPTOR_PK, false);
        TableDescriptor raw =
                TableDescriptor.builder(DATA1_TABLE_DESCRIPTOR_PK)
                        .customProperty(key, "ts")
                        .build();
        TablePath other = tableNames.tablePath("test_db", "raw_create");
        assertThatThrownBy(() -> admin.createTable(other, raw, false).get())
                .cause()
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining(key);
        for (String legacyKey :
                Arrays.asList(
                        "fields.ts.sequence-group",
                        "fields.ts.sequence-group.remove-record-on-delete")) {
            String value = legacyKey.endsWith("remove-record-on-delete") ? "true" : "v";
            TableDescriptor legacy =
                    TableDescriptor.builder(DATA1_TABLE_DESCRIPTOR_PK)
                            .customProperty(legacyKey, value)
                            .build();
            assertThatThrownBy(() -> admin.createTable(other, legacy, false).get())
                    .cause()
                    .isInstanceOf(InvalidTableException.class)
                    .hasMessageContaining(legacyKey)
                    .hasMessageContaining("sequence-group.<name>");
            assertThatThrownBy(
                            () ->
                                    admin.alterTable(
                                                    path,
                                                    Collections.singletonList(
                                                            TableChange.set(legacyKey, value)),
                                                    false)
                                            .get())
                    .cause()
                    .isInstanceOf(InvalidAlterTableException.class)
                    .hasMessageContaining(legacyKey)
                    .hasMessageContaining("sequence-group.<name>");
        }
        for (String option :
                Arrays.asList(
                        key,
                        "sequence-group.g.columns",
                        "sequence-group.g.remove-record-on-delete")) {
            for (TableChange change :
                    Arrays.asList(TableChange.set(option, "v"), TableChange.reset(option))) {
                assertThatThrownBy(
                                () ->
                                        admin.alterTable(
                                                        path,
                                                        Collections.singletonList(change),
                                                        false)
                                                .get())
                        .cause()
                        .isInstanceOf(InvalidAlterTableException.class)
                        .hasMessageContaining(option);
            }
        }
    }

    @Test
    void testPhysicalBucketLookupUsesVerifiedSchema() throws Exception {
        TablePath path = tableNames.tablePath("test_db", "physical_lookup");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("value", DataTypes.STRING())
                                        .primaryKey("id")
                                        .build())
                        .distributedBy(1)
                        .build();
        long tableId = createTable(path, descriptor, true);
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);
        try (Table table = conn.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, "one"));
            writer.flush();
            TableBucket bucket = new TableBucket(tableId, 0);
            assertThatThrownBy(
                            () ->
                                    table.newLookup()
                                            .enableInsertIfNotExists()
                                            .createLookuper(bucket))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> table.newLookup().lookupBy("value").createLookuper(bucket))
                    .isInstanceOf(IllegalArgumentException.class);
            Lookuper lookup = table.newLookup().createLookuper(bucket);
            List<InternalRow> rows = lookup.lookup(row(1)).get(10, TimeUnit.SECONDS).getRowList();
            assertThat(rows).hasSize(1);
            assertThat(rows.get(0).getInt(0)).isEqualTo(1);
            assertThat(rows.get(0).getString(1).toString()).isEqualTo("one");
            assertThat(lookup.lookup(row(2)).get(10, TimeUnit.SECONDS).getRowList()).isEmpty();
            admin.dropTable(path, false).get();
            createTable(path, descriptor, true);
            assertThatThrownBy(() -> admin.getTableSchema(path, tableId, 1).get())
                    .hasRootCauseInstanceOf(TableNotExistException.class);
        }
    }

    @Test
    void testListPartitionInfos() throws Exception {
        String dbName = "test_db";
        TablePath nonPartitionedTablePath =
                tableNames.tablePath(dbName, "test_non_partitioned_table");
        createTable(nonPartitionedTablePath, DATA1_TABLE_DESCRIPTOR_PK, false);
        assertThatThrownBy(() -> admin.listPartitionInfos(nonPartitionedTablePath).get())
                .cause()
                .isInstanceOf(TableNotPartitionedException.class)
                .hasMessage("Table '%s' is not a partitioned table.", nonPartitionedTablePath);

        TableDescriptor partitionedTable =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.STRING())
                                        .column("name", DataTypes.STRING())
                                        .column("pt", DataTypes.STRING())
                                        .primaryKey("id", "pt")
                                        .build())
                        .distributedBy(3, "id")
                        .partitionedBy("pt")
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_KEY, "pt")
                        .property(
                                ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT,
                                AutoPartitionTimeUnit.YEAR)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, PAIMON)
                        .property(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED, true)
                        .build();
        TablePath partitionedTablePath = tableNames.tablePath(dbName, "test_partitioned_table");
        admin.createTable(partitionedTablePath, partitionedTable, false).get();
        Map<String, Long> partitionIdByNames =
                FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(
                        partitionedTablePath,
                        ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE.defaultValue() + 1);
        assertThat(partitionIdByNames).containsKey(HISTORICAL_PARTITION_VALUE);

        List<PartitionInfo> partitionInfos = admin.listPartitionInfos(partitionedTablePath).get();
        assertThat(partitionInfos)
                .hasSize(partitionIdByNames.size() - 1)
                .extracting(PartitionInfo::getPartitionName)
                .doesNotContain(HISTORICAL_PARTITION_VALUE);

        List<PartitionInfo> allPartitionInfos =
                admin.listPartitionInfos(partitionedTablePath, true).get();
        assertThat(allPartitionInfos)
                .hasSize(partitionIdByNames.size())
                .extracting(PartitionInfo::getPartitionName)
                .contains(HISTORICAL_PARTITION_VALUE);
        PartitionInfo historicalPartitionInfo =
                allPartitionInfos.stream()
                        .filter(
                                partitionInfo ->
                                        HISTORICAL_PARTITION_VALUE.equals(
                                                partitionInfo.getPartitionName()))
                        .findFirst()
                        .get();
        assertThat(historicalPartitionInfo.getPartitionId())
                .isEqualTo(partitionIdByNames.get(HISTORICAL_PARTITION_VALUE));
        assertThat(historicalPartitionInfo.getBucketCount()).isEqualTo(3);

        TableInfo tableInfo = admin.getTableInfo(partitionedTablePath).get();
        RowType partitionType = partitionRowType(tableInfo);
        PredicateBuilder builder = new PredicateBuilder(partitionType);
        String matchingName = partitionInfos.get(0).getPartitionName();
        Predicate matching = builder.equal(0, BinaryString.fromString(matchingName));
        assertThat(admin.listPartitionInfosByPredicate(tableInfo, matching, true).get())
                .containsExactlyInAnyOrder(partitionInfos.get(0), historicalPartitionInfo);
        assertThat(admin.listPartitionInfosByPredicate(tableInfo, matching, false).get())
                .containsExactly(partitionInfos.get(0));
        Predicate noMatch = builder.equal(0, BinaryString.fromString("not_an_active_partition"));
        assertThat(admin.listPartitionInfosByPredicate(partitionedTablePath, noMatch, true).get())
                .containsExactly(historicalPartitionInfo);
        assertThat(admin.listPartitionInfosByPredicate(tableInfo, noMatch, false).get()).isEmpty();

        FlussAdmin flussAdmin = (FlussAdmin) admin;
        ListPartitionInfosResponse filteredResponse =
                flussAdmin
                        .getAdminReadOnlyGateway()
                        .listPartitionInfos(
                                requestFor(partitionedTablePath, true)
                                        .setPartitionPredicate(
                                                PredicateMessageUtils.toPbPredicate(
                                                        noMatch, partitionType)))
                        .get();
        assertThat(filteredResponse.isSystemPartitionsIncluded()).isTrue();
        assertThat(ClientRpcMessageUtils.toPartitionInfos(filteredResponse, -1))
                .containsExactly(historicalPartitionInfo);
        ListPartitionInfosRequest legacyRequest = requestFor(partitionedTablePath, false);
        ListPartitionInfosResponse legacyResponse =
                flussAdmin.getAdminReadOnlyGateway().listPartitionInfos(legacyRequest).get();
        assertThat(legacyResponse.hasSystemPartitionsIncluded()).isFalse();
        List<PartitionInfo> legacyCompatibleInfos =
                flussAdmin
                        .handleListPartitionInfosResponse(
                                partitionedTablePath, true, legacyResponse)
                        .get();
        assertThat(legacyCompatibleInfos)
                .hasSize(partitionIdByNames.size())
                .extracting(PartitionInfo::getPartitionName)
                .contains(HISTORICAL_PARTITION_VALUE);
        legacyResponse.setSystemPartitionsIncluded(false);
        assertThat(
                        flussAdmin
                                .handleListPartitionInfosResponse(
                                        partitionedTablePath, true, legacyResponse)
                                .get())
                .extracting(PartitionInfo::getPartitionName)
                .contains(HISTORICAL_PARTITION_VALUE);

        TablePath noSystemPartitionTablePath =
                tableNames.tablePath(dbName, "test_partitioned_table_without_system_partition");
        admin.createTable(noSystemPartitionTablePath, DATA1_PARTITIONED_TABLE_DESCRIPTOR, false)
                .get();
        ListPartitionInfosResponse responseWithoutSystemPartitions =
                flussAdmin
                        .getAdminReadOnlyGateway()
                        .listPartitionInfos(requestFor(noSystemPartitionTablePath, true))
                        .get();
        assertThat(responseWithoutSystemPartitions.hasSystemPartitionsIncluded()).isTrue();
        assertThat(responseWithoutSystemPartitions.isSystemPartitionsIncluded()).isTrue();
        TableInfo noSystemTableInfo = admin.getTableInfo(noSystemPartitionTablePath).get();
        assertThat(
                        admin.listPartitionInfosByPredicate(
                                        noSystemTableInfo,
                                        new PredicateBuilder(partitionRowType(noSystemTableInfo))
                                                .equal(0, BinaryString.fromString("missing")),
                                        true)
                                .get())
                .isEmpty();

        ListPartitionInfosResponse legacyResponseWithoutSystemPartitions =
                flussAdmin
                        .getAdminReadOnlyGateway()
                        .listPartitionInfos(requestFor(noSystemPartitionTablePath, false))
                        .get();
        assertThat(
                        flussAdmin
                                .handleListPartitionInfosResponse(
                                        noSystemPartitionTablePath,
                                        true,
                                        legacyResponseWithoutSystemPartitions)
                                .get())
                .extracting(PartitionInfo::getPartitionName)
                .doesNotContain(HISTORICAL_PARTITION_VALUE);
    }

    @Test
    void testListPartitionInfosByPredicate() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db", "partition_predicate_listing");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("pt", DataTypes.INT())
                                        .build())
                        .distributedBy(1)
                        .partitionedBy("pt")
                        .build();
        createTable(tablePath, descriptor, false);
        for (String value : Arrays.asList("1", "2", "10", "20", "100")) {
            admin.createPartition(
                            tablePath,
                            new PartitionSpec(Collections.singletonMap("pt", value)),
                            false)
                    .get();
        }

        TableInfo tableInfo = admin.getTableInfo(tablePath).get();
        PredicateBuilder builder = new PredicateBuilder(partitionRowType(tableInfo));
        Predicate range =
                PredicateBuilder.and(builder.greaterOrEqual(0, 10), builder.lessThan(0, 100));
        ListPartitionInfosRequest request =
                requestFor(tablePath, false)
                        .setPartitionPredicate(
                                PredicateMessageUtils.toPbPredicate(
                                        range, partitionRowType(tableInfo)));
        FlussAdmin flussAdmin = (FlussAdmin) admin;
        assertThat(
                        flussAdmin
                                .getAdminReadOnlyGateway()
                                .listPartitionInfos(request)
                                .get()
                                .getPartitionsInfosList())
                .hasSize(2);
        assertThat(admin.listPartitionInfosByPredicate(tableInfo, range, false).get())
                .extracting(PartitionInfo::getPartitionName)
                .containsExactlyInAnyOrder("10", "20");
        assertThat(
                        admin.listPartitionInfosByPredicate(tablePath, builder.equal(0, 999), false)
                                .get())
                .isEmpty();
        assertThat(
                        admin.listPartitionInfosByPredicate(
                                        tableInfo, builder.in(0, Arrays.asList(1, 100)), false)
                                .get())
                .extracting(PartitionInfo::getPartitionName)
                .containsExactlyInAnyOrder("1", "100");

        Predicate nonPartitionPredicate = new PredicateBuilder(tableInfo.getRowType()).equal(0, 1);
        request.setPartitionPredicate(
                PredicateMessageUtils.toPbPredicate(nonPartitionPredicate, tableInfo.getRowType()));
        assertThatThrownBy(
                        () ->
                                flussAdmin
                                        .getAdminReadOnlyGateway()
                                        .listPartitionInfos(request)
                                        .get())
                .cause()
                .isInstanceOf(InvalidPartitionException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testListPartitionInfosByPredicateRejectsConflictingFilters(boolean includeSystemPartitions)
            throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db", "conflicting_partition_filters");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("pt", DataTypes.INT())
                                        .build())
                        .distributedBy(1)
                        .partitionedBy("pt")
                        .build();
        createTable(tablePath, descriptor, false);
        TableInfo tableInfo = admin.getTableInfo(tablePath).get();
        RowType partitionType = partitionRowType(tableInfo);
        Predicate predicate = new PredicateBuilder(partitionType).equal(0, 1);
        ListPartitionInfosRequest request =
                requestFor(tablePath, includeSystemPartitions)
                        .setPartitionPredicate(
                                PredicateMessageUtils.toPbPredicate(predicate, partitionType));
        request.setPartialPartitionSpec(
                ClientRpcMessageUtils.makePbPartitionSpec(
                        new PartitionSpec(Collections.singletonMap("pt", "1"))));

        FlussAdmin flussAdmin = (FlussAdmin) admin;
        assertThatThrownBy(
                        () ->
                                flussAdmin
                                        .getAdminReadOnlyGateway()
                                        .listPartitionInfos(request)
                                        .get())
                .cause()
                .isInstanceOf(InvalidPartitionException.class);
    }

    @Test
    void testListPartitionInfosByPredicateWithReorderedKeys() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db", "reordered_partition_keys");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("dt", DataTypes.DATE())
                                        .column("region", DataTypes.STRING())
                                        .build())
                        .distributedBy(1)
                        .partitionedBy("region", "dt")
                        .build();
        createTable(tablePath, descriptor, false);
        for (String[] values :
                new String[][] {
                    {"us", "2026-01-01"},
                    {"eu", "2026-01-31"},
                    {"us", "2026-02-01"},
                    {"ap", "2026-01-15"}
                }) {
            Map<String, String> spec = new HashMap<>();
            spec.put("region", values[0]);
            spec.put("dt", values[1]);
            admin.createPartition(tablePath, new PartitionSpec(spec), false).get();
        }

        TableInfo tableInfo = admin.getTableInfo(tablePath).get();
        RowType partitionType = partitionRowType(tableInfo);
        PredicateBuilder builder = new PredicateBuilder(partitionType);
        Predicate predicate =
                PredicateBuilder.and(
                        Arrays.asList(
                                builder.in(
                                        0,
                                        Arrays.asList(
                                                BinaryString.fromString("us"),
                                                BinaryString.fromString("eu"))),
                                builder.greaterOrEqual(
                                        1, (int) LocalDate.of(2026, 1, 1).toEpochDay()),
                                builder.lessThan(1, (int) LocalDate.of(2026, 2, 1).toEpochDay())));
        ListPartitionInfosRequest request =
                requestFor(tablePath, false)
                        .setPartitionPredicate(
                                PredicateMessageUtils.toPbPredicate(predicate, partitionType));
        FlussAdmin flussAdmin = (FlussAdmin) admin;
        assertThat(
                        ClientRpcMessageUtils.toPartitionInfos(
                                flussAdmin
                                        .getAdminReadOnlyGateway()
                                        .listPartitionInfos(request)
                                        .get(),
                                -1))
                .extracting(PartitionInfo::getPartitionName)
                .containsExactlyInAnyOrder("us$2026-01-01", "eu$2026-01-31");
        assertThat(admin.listPartitionInfosByPredicate(tableInfo, predicate, false).get())
                .extracting(PartitionInfo::getPartitionName)
                .containsExactlyInAnyOrder("us$2026-01-01", "eu$2026-01-31");

        PartitionSpec invalid =
                newPartitionSpec(Arrays.asList("dt", "region"), Arrays.asList("2026-02-30", "eu"));
        assertThatThrownBy(() -> admin.createPartition(tablePath, invalid, false).get())
                .cause()
                .isInstanceOf(InvalidPartitionException.class)
                .hasMessageContaining("2026-02-30")
                .hasMessageContaining("dt")
                .hasMessageContaining("DATE");
        Predicate regionOnly = builder.equal(0, BinaryString.fromString("us"));
        assertThat(admin.listPartitionInfosByPredicate(tableInfo, regionOnly, false).get())
                .extracting(PartitionInfo::getPartitionName)
                .containsExactlyInAnyOrder("us$2026-01-01", "us$2026-02-01");
    }

    @Test
    void testLegacyPartitionWithInvalidValue() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db", "legacy_partition");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("dt", DataTypes.DATE())
                                        .build())
                        .distributedBy(1)
                        .partitionedBy("dt")
                        .build();
        long tableId = createTable(tablePath, descriptor, false);
        TableInfo tableInfo = admin.getTableInfo(tablePath).get();
        // Simulate a partition registered by an older coordinator before type validation.
        ResolvedPartitionSpec legacy = ResolvedPartitionSpec.fromPartitionValue("dt", "bad_date");
        FLUSS_CLUSTER_EXTENSION
                .getMetadataManager()
                .createPartition(
                        tablePath,
                        tableId,
                        tableInfo.getRemoteDataDir(),
                        new PartitionAssignment(
                                tableId, Collections.singletonMap(0, BucketAssignment.of(0, 1, 2))),
                        legacy,
                        false,
                        1);

        admin.createPartition(tablePath, legacy.toPartitionSpec(), true).get();
        assertThatThrownBy(
                        () ->
                                admin.createPartition(tablePath, legacy.toPartitionSpec(), false)
                                        .get())
                .cause()
                .isInstanceOf(PartitionAlreadyExistsException.class);
        Predicate predicate = new PredicateBuilder(partitionRowType(tableInfo)).equal(0, 0);
        assertThatThrownBy(
                        () ->
                                admin.listPartitionInfosByPredicate(tableInfo, predicate, false)
                                        .get())
                .cause()
                .hasMessageContaining("partition 'bad_date'")
                .hasMessageContaining("DATE");
        admin.dropPartition(tablePath, legacy.toPartitionSpec(), false).get();
        assertThat(admin.listPartitionInfos(tablePath).get()).isEmpty();
        assertThatThrownBy(
                        () ->
                                admin.createPartition(tablePath, legacy.toPartitionSpec(), true)
                                        .get())
                .cause()
                .isInstanceOf(InvalidPartitionException.class);
    }

    @Test
    void testDescribeClusterDuringRollingUpgrade() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db", "describe_cluster_table");
        long tableId = createTable(tablePath, DATA1_TABLE_DESCRIPTOR_PK, true);
        waitAllReplicasReady(tableId, 3);

        // Phase 1: Cluster is healthy - every live server is reported, hosts replicas of the
        // created table (replication factor 3 on 3 servers) and is green. The cluster is shared
        // with other tests, so wait until residue from them (e.g. a recovering ISR) has settled
        // before taking the snapshot asserted below.
        waitUntil(
                () ->
                        admin.describeCluster().get().getTabletServerLoads().values().stream()
                                .allMatch(FlussAdmin2ITCase::isServerGreen),
                Duration.ofMinutes(1),
                "All tablet servers should be green before the rolling upgrade starts");

        ClusterDescription description = admin.describeCluster().get();
        assertThat(description.getCoordinatorServer())
                .contains(FLUSS_CLUSTER_EXTENSION.getCoordinatorServerNode());
        assertThat(description.getTabletServers()).containsOnlyKeys(0, 1, 2);
        Collection<TabletServerDescription> servers = description.getTabletServerLoads().values();
        assertThat(servers).extracting(TabletServerDescription::getServerId).contains(0, 1, 2);
        for (TabletServerDescription server : servers) {
            assertThat(server.getNumReplicas()).isGreaterThan(0);
            assertThat(isServerGreen(server)).isTrue();
        }

        // Phase 2: Stop one tablet server (simulate server crash during rolling upgrade). It must
        // still be reported with its assigned replicas, but no longer green - an operator must
        // not treat it as safe to remove.
        int stoppedServerId = 0;
        FLUSS_CLUSTER_EXTENSION.stopTabletServer(stoppedServerId);
        try {
            FLUSS_CLUSTER_EXTENSION.assertHasTabletServerNumber(2);

            for (int bucket = 0; bucket < 3; bucket++) {
                TableBucket tb = new TableBucket(tableId, bucket);
                FLUSS_CLUSTER_EXTENSION.waitUntilReplicaShrinkFromIsr(tb, stoppedServerId);
            }

            description = admin.describeCluster().get();
            assertThat(description.getTabletServers()).doesNotContainKey(stoppedServerId);
            assertThat(description.getTabletServerLoads()).containsKey(stoppedServerId);
            TabletServerDescription stopped =
                    description.getTabletServerLoads().get(stoppedServerId);
            assertThat(stopped.getNumReplicas()).isGreaterThan(0);
            assertThat(stopped.getInSyncReplicas()).isLessThan(stopped.getNumReplicas());
        } finally {
            FLUSS_CLUSTER_EXTENSION.startTabletServer(stoppedServerId);
        }

        FLUSS_CLUSTER_EXTENSION.assertHasTabletServerNumber(3);

        for (int bucket = 0; bucket < 3; bucket++) {
            TableBucket tb = new TableBucket(tableId, bucket);
            FLUSS_CLUSTER_EXTENSION.waitUntilReplicaExpandToIsr(tb, stoppedServerId);
        }

        waitUntil(
                () ->
                        admin.describeCluster().get().getTabletServerLoads().values().stream()
                                .allMatch(FlussAdmin2ITCase::isServerGreen),
                Duration.ofMinutes(1),
                "All tablet servers should become green again after server restart");
    }

    @Test
    void testTabletServerVersionsDuringRollingUpgrade() throws Exception {
        String jarVersion = TabletServer.class.getPackage().getImplementationVersion();
        Configuration config = new Configuration();
        config.set(ConfigOptions.TABLET_SERVER_SOFTWARE_VERSION, " 1.1.0-vendor.2 ");
        FLUSS_CLUSTER_EXTENSION.restartTabletServer(0, config);
        try {
            assertTabletServerVersions("1.1.0-vendor.2", jarVersion);
            restartCoordinatorServer(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient());
            assertTabletServerVersions("1.1.0-vendor.2", jarVersion);
            assertThat(admin.getServerNodes().get())
                    .allMatch(node -> node.softwareVersion() == null);
        } finally {
            config.set(ConfigOptions.TABLET_SERVER_SOFTWARE_VERSION, "  ");
            FLUSS_CLUSTER_EXTENSION.restartTabletServer(0, config);
        }
        assertTabletServerVersions(jarVersion, jarVersion);
    }

    private void assertTabletServerVersions(
            @Nullable String version0, @Nullable String otherVersion) {
        retry(
                Duration.ofSeconds(30),
                () ->
                        assertThat(admin.describeCluster().get().getTabletServers().values())
                                .extracting(ServerNode::id, ServerNode::softwareVersion)
                                .containsExactly(
                                        tuple(0, version0),
                                        tuple(1, otherVersion),
                                        tuple(2, otherVersion)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testClusterDiscoveryAfterCoordinatorServerRestart(boolean describeCluster)
            throws Exception {
        admin.addServerTag(Collections.singletonList(0), ServerTag.TEMPORARY_OFFLINE).get();
        try {
            ServerNode staleCoordinator = FLUSS_CLUSTER_EXTENSION.getCoordinatorServerNode();
            assertThat(admin.describeCluster().get().getCoordinatorServer())
                    .contains(staleCoordinator);

            // Reuse the same admin with stale coordinator metadata after the address changes.
            restartCoordinatorServer(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient());
            ServerNode newCoordinator = FLUSS_CLUSTER_EXTENSION.getCoordinatorServerNode();
            assertThat(newCoordinator).isNotEqualTo(staleCoordinator);

            List<ServerNode> serverNodes;
            if (describeCluster) {
                ClusterDescription description = admin.describeCluster().get();
                assertThat(description.getCoordinatorServer()).contains(newCoordinator);
                assertThat(description.getTabletServerLoads()).containsOnlyKeys(0, 1, 2);
                assertThat(description.getTabletServers().values())
                        .filteredOn(node -> node.serverTag() != null)
                        .extracting(ServerNode::id, ServerNode::serverTag)
                        .containsExactly(tuple(0, ServerTag.TEMPORARY_OFFLINE));
                serverNodes = new ArrayList<>(description.getTabletServers().values());
                serverNodes.add(description.getCoordinatorServer().get());
            } else {
                serverNodes = admin.getServerNodes().get();
                assertThat(serverNodes).allMatch(node -> node.serverTag() == null);
            }
            List<ServerNode> expectedNodes = new ArrayList<>();
            expectedNodes.add(newCoordinator);
            expectedNodes.addAll(FLUSS_CLUSTER_EXTENSION.getTabletServerNodes());
            assertThat(serverNodes).containsExactlyInAnyOrderElementsOf(expectedNodes);
        } finally {
            // Discovery can return fresh nodes without updating the cached mutation gateway.
            ((FlussConnection) conn).getMetadataUpdater().refreshClusterUntilAvailable();
            admin.removeServerTag(Collections.singletonList(0), ServerTag.TEMPORARY_OFFLINE).get();
        }
    }

    @Test
    void testListOffsetsByPhysicalTableId() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db", "test_offsets_by_table_id");
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                        .distributedBy(1)
                        .build();

        long tableId = createTable(tablePath, tableDescriptor, false);
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);

        List<Integer> buckets = Collections.singletonList(0);

        for (OffsetSpec offsetSpec :
                new OffsetSpec[] {new OffsetSpec.EarliestSpec(), new OffsetSpec.LatestSpec()}) {
            assertThat(admin.listOffsets(tablePath, tableId, null, buckets, offsetSpec).all().get())
                    .isEqualTo(admin.listOffsets(tablePath, buckets, offsetSpec).all().get());
        }

        assertThatThrownBy(
                        () ->
                                admin.listOffsets(
                                        tablePath,
                                        tableId,
                                        123L,
                                        buckets,
                                        new OffsetSpec.LatestSpec()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testListOffsetsByPhysicalPartitionId() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db", "test_offsets_by_partition_id");
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("pt", DataTypes.STRING())
                                        .build())
                        .distributedBy(1)
                        .partitionedBy("pt")
                        .build();

        long tableId = createTable(tablePath, tableDescriptor, false);
        String partitionName = "2026";
        PartitionSpec partitionSpec = newPartitionSpec("pt", partitionName);

        admin.createPartition(tablePath, partitionSpec, false).get();

        List<PartitionInfo> partitionInfos = admin.listPartitionInfos(tablePath).get();
        assertThat(partitionInfos).hasSize(1);

        long originalPartitionId = partitionInfos.get(0).getPartitionId();
        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, originalPartitionId);

        List<Integer> buckets = Collections.singletonList(0);
        OffsetSpec offsetSpec = new OffsetSpec.LatestSpec();

        long originalStartOffset =
                admin.listOffsets(tablePath, tableId, originalPartitionId, buckets, offsetSpec)
                        .all()
                        .get()
                        .get(0);

        appendPartitionRecords(conn, tablePath, partitionName, 2);

        long originalLatestOffset =
                admin.listOffsets(tablePath, tableId, originalPartitionId, buckets, offsetSpec)
                        .all()
                        .get()
                        .get(0);

        assertThat(originalLatestOffset - originalStartOffset).isEqualTo(2);
        assertThat(admin.listOffsets(tablePath, partitionName, buckets, offsetSpec).all().get())
                .containsEntry(0, originalLatestOffset);

        assertThatThrownBy(() -> admin.listOffsets(tablePath, tableId, null, buckets, offsetSpec))
                .isInstanceOf(IllegalArgumentException.class);

        admin.dropPartition(tablePath, partitionSpec, false).get();
        admin.createPartition(tablePath, partitionSpec, false).get();

        List<PartitionInfo> recreatedPartitions = admin.listPartitionInfos(tablePath).get();
        assertThat(recreatedPartitions).hasSize(1);

        long recreatedPartitionId = recreatedPartitions.get(0).getPartitionId();
        assertThat(recreatedPartitionId).isNotEqualTo(originalPartitionId);

        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, recreatedPartitionId);

        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(
                                        FLUSS_CLUSTER_EXTENSION
                                                .getZooKeeperClient()
                                                .getPartitionAssignment(originalPartitionId))
                                .isEmpty());

        try (Connection connection = ConnectionFactory.createConnection(clientConf)) {
            Admin refreshedAdmin = connection.getAdmin();

            long recreatedStartOffset =
                    refreshedAdmin
                            .listOffsets(
                                    tablePath, tableId, recreatedPartitionId, buckets, offsetSpec)
                            .all()
                            .get()
                            .get(0);

            appendPartitionRecords(connection, tablePath, partitionName, 5);

            long recreatedLatestOffset =
                    refreshedAdmin
                            .listOffsets(
                                    tablePath, tableId, recreatedPartitionId, buckets, offsetSpec)
                            .all()
                            .get()
                            .get(0);

            assertThat(recreatedLatestOffset - recreatedStartOffset).isEqualTo(5);

            assertThat(
                            refreshedAdmin
                                    .listOffsets(tablePath, partitionName, buckets, offsetSpec)
                                    .all()
                                    .get())
                    .containsEntry(0, recreatedLatestOffset);

            assertThatThrownBy(
                            () ->
                                    refreshedAdmin
                                            .listOffsets(
                                                    tablePath,
                                                    tableId,
                                                    originalPartitionId,
                                                    buckets,
                                                    offsetSpec)
                                            .all()
                                            .get())
                    .satisfies(
                            throwable ->
                                    assertThat(ExceptionUtils.stripFutureException(throwable))
                                            .isInstanceOfAny(
                                                    PartitionNotExistException.class,
                                                    LeaderNotAvailableException.class));
        }
    }

    @Test
    void testListOffsetsAfterTableRecreation() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db", "test_offsets_recreated_table");
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                        .distributedBy(1)
                        .build();

        long originalTableId = createTable(tablePath, tableDescriptor, false);
        admin.dropTable(tablePath, false).get();
        admin.createTable(tablePath, tableDescriptor, false).get();

        TableInfo recreatedTableInfo = admin.getTableInfo(tablePath).get();
        long recreatedTableId = recreatedTableInfo.getTableId();

        assertThat(recreatedTableId).isNotEqualTo(originalTableId);

        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(recreatedTableId);

        List<Integer> buckets = Collections.singletonList(0);
        OffsetSpec offsetSpec = new OffsetSpec.LatestSpec();

        try (Connection connection = ConnectionFactory.createConnection(clientConf)) {
            Admin refreshedAdmin = connection.getAdmin();

            assertThatThrownBy(
                            () ->
                                    refreshedAdmin.listOffsets(
                                            tablePath, originalTableId, null, buckets, offsetSpec))
                    .isInstanceOf(TableNotExistException.class);

            assertThat(
                            refreshedAdmin
                                    .listOffsets(
                                            tablePath, recreatedTableId, null, buckets, offsetSpec)
                                    .all()
                                    .get())
                    .containsKey(0);
        }
    }

    private static ListPartitionInfosRequest requestFor(
            TablePath tablePath, boolean includeSystemPartitions) {
        ListPartitionInfosRequest request =
                new ListPartitionInfosRequest()
                        .setTablePath(
                                new PbTablePath()
                                        .setDatabaseName(tablePath.getDatabaseName())
                                        .setTableName(tablePath.getTableName()));
        if (includeSystemPartitions) {
            request.setIncludeSystemPartitions(true);
        }
        return request;
    }

    private static boolean isServerGreen(TabletServerDescription server) {
        return server.getInSyncReplicas() == server.getNumReplicas()
                && server.getActiveLeaderReplicas() == server.getNumLeaderReplicas()
                && server.getLeaderlessReplicas() == 0;
    }

    private static void appendPartitionRecords(
            Connection connection, TablePath tablePath, String partitionValue, int recordCount)
            throws Exception {
        try (Table table = connection.getTable(tablePath)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int i = 0; i < recordCount; i++) {
                writer.append(row(i, partitionValue));
            }
            writer.flush();
        }
    }
}
