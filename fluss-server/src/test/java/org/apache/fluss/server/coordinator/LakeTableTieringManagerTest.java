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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.FencedTieringEpochException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.lake.committer.TieringStats;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.entity.LakeTieringTableInfo;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.utils.timer.DefaultTimer;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.clock.ManualClock;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.apache.fluss.server.coordinator.LakeTableTieringManager.TIERING_SERVICE_TIMEOUT_MS;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link LakeTableTieringManager}. */
class LakeTableTieringManagerTest {

    private LakeTableTieringManager tableTieringManager;
    private ManualClock manualClock;
    private ManuallyTriggeredScheduledExecutorService lakeTieringServiceTimeoutChecker;
    private String remoteDataDir;

    @BeforeEach
    void beforeEach() {
        manualClock = new ManualClock();
        lakeTieringServiceTimeoutChecker = new ManuallyTriggeredScheduledExecutorService();
        tableTieringManager = createLakeTableTieringManager();
        remoteDataDir = "/tmp/fluss/remote-data";
    }

    private LakeTableTieringManager createLakeTableTieringManager() {
        return new LakeTableTieringManager(
                new DefaultTimer("delay lake tiering", 1_000, 20, manualClock),
                lakeTieringServiceTimeoutChecker,
                manualClock,
                TestingMetricGroups.LAKE_TIERING_METRICS);
    }

    @Test
    void testInitLakeTableTieringManagerWithTables() {
        long tableId1 = 1L;
        TablePath tablePath1 = TablePath.of("db", "table1");
        TableInfo tableInfo1 = createTableInfo(tableId1, tablePath1, Duration.ofMinutes(3));

        long tableId2 = 2L;
        TablePath tablePath2 = TablePath.of("db", "table2");
        TableInfo tableInfo2 = createTableInfo(tableId2, tablePath2, Duration.ofMinutes(3));

        List<Tuple2<TableInfo, Long>> lakeTables =
                Arrays.asList(
                        Tuple2.of(tableInfo1, manualClock.milliseconds()),
                        // the last lake snapshot of table2 is older than 3 minutes, should be
                        // tiered right now
                        Tuple2.of(
                                tableInfo2,
                                manualClock.milliseconds() - Duration.ofMinutes(3).toMillis()));
        tableTieringManager.initWithLakeTables(lakeTables);
        // table2 should be PENDING at once without async scheduling
        assertRequestTable(tableId2, tablePath2, 1);

        // advance 3 min to trigger table1 to be tiered
        manualClock.advanceTime(Duration.ofMinutes(3));
        assertRequestTable(tableId1, tablePath1, 1);
    }

    @Test
    void testAddNewLakeTable() {
        long tableId1 = 1L;
        TablePath tablePath1 = TablePath.of("db", "table");
        TableInfo tableInfo1 = createTableInfo(tableId1, tablePath1, Duration.ofSeconds(10));
        tableTieringManager.addNewLakeTable(tableInfo1);

        // advance time to trigger the table tiering
        manualClock.advanceTime(Duration.ofSeconds(10));
        assertRequestTable(tableId1, tablePath1, 1);
    }

    @Test
    void testRemoveLakeTable() {
        long tableId1 = 1L;
        TablePath tablePath1 = TablePath.of("db", "table");
        TableInfo tableInfo1 = createTableInfo(tableId1, tablePath1, Duration.ofSeconds(10));
        tableTieringManager.addNewLakeTable(tableInfo1);

        long tableId2 = 2L;
        TablePath tablePath2 = TablePath.of("db", "table2");
        TableInfo tableInfo2 = createTableInfo(tableId2, tablePath2, Duration.ofSeconds(10));
        tableTieringManager.addNewLakeTable(tableInfo2);

        // remove the tableId1
        tableTieringManager.removeLakeTable(tableId1);

        // advance time to trigger the table tiering
        manualClock.advanceTime(Duration.ofSeconds(10));
        // shouldn't get tableId1, should only get tableId2
        assertRequestTable(tableId2, tablePath2, 1);

        // verify the request for table1 should throw table not exist exception
        assertThatThrownBy(() -> tableTieringManager.renewTieringHeartbeat(tableId1, 1))
                .isInstanceOf(TableNotExistException.class)
                .hasMessage("The table %d doesn't exist.", tableId1);
        assertThatThrownBy(() -> tableTieringManager.reportTieringFail(tableId1, 1))
                .isInstanceOf(TableNotExistException.class)
                .hasMessage("The table %d doesn't exist.", tableId1);
        assertThatThrownBy(
                        () ->
                                tableTieringManager.finishTableTiering(
                                        tableId1, 1, false, TieringStats.UNKNOWN))
                .isInstanceOf(TableNotExistException.class)
                .hasMessage("The table %d doesn't exist.", tableId1);
    }

    @Test
    void testFinishTableTieringReTriggerSchedule() {
        long tieredEpoch = 1;
        long tableId1 = 1L;
        TablePath tablePath1 = TablePath.of("db", "table");
        TableInfo tableInfo1 = createTableInfo(tableId1, tablePath1, Duration.ofSeconds(10));
        tableTieringManager.addNewLakeTable(tableInfo1);

        manualClock.advanceTime(Duration.ofSeconds(10));
        // check requested table
        assertRequestTable(tableId1, tablePath1, 1);

        // request table should return null
        assertThat(tableTieringManager.requestTable()).isNull();

        // mock lake tiering finish one-round tiering
        manualClock.advanceTime(Duration.ofSeconds(1));
        tableTieringManager.finishTableTiering(
                tableId1, tieredEpoch, false, new TieringStats(1024L, 100L));

        long firstCompletionTime = manualClock.milliseconds();
        manualClock.advanceTime(Duration.ofMillis(50));
        tableTieringManager.finishTableTiering(
                tableId1, tieredEpoch, false, new TieringStats(2048L, 200L));

        assertThat(tableTieringManager.getTableState(tableId1))
                .isEqualTo(LakeTableTieringManager.TieringState.Scheduled);
        assertThat(tableTieringManager.getTableLastSuccessTime(tableId1))
                .isEqualTo(firstCompletionTime);
        assertThat(tableTieringManager.getLastTieringResultField(tableId1, r -> r.tierDuration))
                .isEqualTo(1000L);
        assertThat(tableTieringManager.getLastTieringResultField(tableId1, r -> r.fileSize))
                .isEqualTo(1024L);
        assertThat(tableTieringManager.getLastTieringResultField(tableId1, r -> r.recordCount))
                .isEqualTo(100L);

        // The duplicate must not reschedule the next round from the duplicate report time.
        assertThat(tableTieringManager.requestTable()).isNull();
        manualClock.advanceTime(Duration.ofSeconds(4));
        assertThat(tableTieringManager.requestTable()).isNull();
        manualClock.advanceTime(Duration.ofMillis(5950));
        assertRequestTable(tableId1, tablePath1, 2);
    }

    @Test
    void testTieringServiceTimeOutReTriggerPending() {
        long tableId1 = 1L;
        TablePath tablePath1 = TablePath.of("db", "table1");
        TableInfo tableInfo1 = createTableInfo(tableId1, tablePath1, Duration.ofSeconds(10));
        tableTieringManager.addNewLakeTable(tableInfo1);
        long tableId2 = 2L;
        TablePath tablePath2 = TablePath.of("db", "table2");
        TableInfo tableInfo2 = createTableInfo(tableId2, tablePath2, Duration.ofSeconds(10));
        tableTieringManager.addNewLakeTable(tableInfo2);

        manualClock.advanceTime(Duration.ofSeconds(10));
        // check requested table
        assertRequestTable(tableId1, tablePath1, 1);
        assertRequestTable(tableId2, tablePath2, 1);

        // advance time and mock tiering service heartbeat
        manualClock.advanceTime(Duration.ofMillis(TIERING_SERVICE_TIMEOUT_MS - 1));
        // tableid1 renew the tiering heartbeat, so that it won't be
        // re-pending after heartbeat timeout
        tableTieringManager.renewTieringHeartbeat(tableId1, 1);
        // should only get table2
        manualClock.advanceTime(Duration.ofSeconds(10));
        lakeTieringServiceTimeoutChecker.triggerPeriodicScheduledTasks();
        assertRequestTable(tableId2, tablePath2, 2);

        // advance a large time to mock tiering service heartbeat timeout
        // and check the request table, the table1 should be re-scheduled
        manualClock.advanceTime(Duration.ofMinutes(5));
        tableTieringManager.checkTieringServiceTimeout();
        assertRequestTable(tableId1, tablePath1, 2);

        // now, assume the previous tiering service come alive, try to send request for the table1
        // should throw FencedTieringEpochException
        assertThatThrownBy(() -> tableTieringManager.renewTieringHeartbeat(tableId1, 1))
                .isInstanceOf(FencedTieringEpochException.class)
                .hasMessage(
                        "The tiering epoch %d is not match current epoch %d in coordinator for table %d.",
                        1, 2, tableId1);
        assertThatThrownBy(() -> tableTieringManager.reportTieringFail(tableId1, 1))
                .isInstanceOf(FencedTieringEpochException.class)
                .hasMessage(
                        "The tiering epoch %d is not match current epoch %d in coordinator for table %d.",
                        1, 2, tableId1);
        assertThatThrownBy(
                        () ->
                                tableTieringManager.finishTableTiering(
                                        tableId1, 1, false, TieringStats.UNKNOWN))
                .isInstanceOf(FencedTieringEpochException.class)
                .hasMessage(
                        "The tiering epoch %d is not match current epoch %d in coordinator for table %d.",
                        1, 2, tableId1);
        assertThatThrownBy(
                        () ->
                                tableTieringManager.finishTableTiering(
                                        tableId1, 3, false, TieringStats.UNKNOWN))
                .isInstanceOf(FencedTieringEpochException.class)
                .hasMessage(
                        "The tiering epoch %d is not match current epoch %d in coordinator for table %d.",
                        3, 2, tableId1);
    }

    @Test
    void testTieringFail() {
        long tableId1 = 1L;
        TablePath tablePath1 = TablePath.of("db", "table1");
        TableInfo tableInfo1 = createTableInfo(tableId1, tablePath1, Duration.ofSeconds(10));
        tableTieringManager.addNewLakeTable(tableInfo1);
        manualClock.advanceTime(Duration.ofSeconds(10));
        assertRequestTable(tableId1, tablePath1, 1);

        // should be re-pending after tiering fail
        tableTieringManager.reportTieringFail(tableId1, 1);
        // we should get the table again
        assertRequestTable(tableId1, tablePath1, 2);
    }

    @Test
    void testGlobalMetrics() throws Exception {
        // Initially no tables - verify counts are 0
        assertThat(tableTieringManager.getPendingTablesCount()).isEqualTo(0);
        assertThat(tableTieringManager.getRunningTablesCount()).isEqualTo(0);

        // Add a table
        long tableId1 = 1L;
        TablePath tablePath1 = TablePath.of("db", "table1");
        TableInfo tableInfo1 = createTableInfo(tableId1, tablePath1, Duration.ofSeconds(10));
        tableTieringManager.addNewLakeTable(tableInfo1);

        // Advance time to make it pending - need to wait for timer to trigger
        manualClock.advanceTime(Duration.ofSeconds(10));

        // Wait for the delayed task to execute and move to pending
        waitValue(
                () ->
                        tableTieringManager.getPendingTablesCount() == 1
                                ? Optional.of(1)
                                : Optional.empty(),
                Duration.ofSeconds(5),
                "Table should be in pending state");

        assertThat(tableTieringManager.getPendingTablesCount()).isEqualTo(1);
        assertThat(tableTieringManager.getRunningTablesCount()).isEqualTo(0);

        // Request table - should transition to tiering
        assertRequestTable(tableId1, tablePath1, 1);
        assertThat(tableTieringManager.getPendingTablesCount()).isEqualTo(0);
        assertThat(tableTieringManager.getRunningTablesCount()).isEqualTo(1);

        // Report failure
        tableTieringManager.reportTieringFail(tableId1, 1);
        assertThat(tableTieringManager.getRunningTablesCount()).isEqualTo(0);
        assertThat(tableTieringManager.getPendingTablesCount()).isEqualTo(1); // back to pending
    }

    @Test
    void testTableLevelMetrics() {
        long tableId1 = 1L;
        TablePath tablePath1 = TablePath.of("db", "table1");
        TableInfo tableInfo1 = createTableInfo(tableId1, tablePath1, Duration.ofSeconds(10));
        tableTieringManager.addNewLakeTable(tableInfo1);

        // Initially, table is just created, lastSuccessTime is the current time
        Long initialTime = tableTieringManager.getTableLastSuccessTime(tableId1);
        assertThat(initialTime).isNotNull();
        assertThat(initialTime).isEqualTo(manualClock.milliseconds());

        // Advance time and request table
        manualClock.advanceTime(Duration.ofSeconds(10));

        // Wait for the delayed task to execute and move to pending
        waitValue(
                () ->
                        tableTieringManager.getTableState(tableId1)
                                        == LakeTableTieringManager.TieringState.Pending
                                ? Optional.of(true)
                                : Optional.empty(),
                Duration.ofSeconds(5),
                "Table should be in pending state");

        // pendingTime should be > 0 when in pending state
        // The table entered pending after the 10s delay, so pendingTime should reflect time since
        // then
        assertThat(tableTieringManager.getTableState(tableId1))
                .isEqualTo(LakeTableTieringManager.TieringState.Pending);

        // Verify pendingTime is 0 initially (just entered pending state)
        assertThat(tableTieringManager.getTablePendingTime(tableId1)).isEqualTo(0L);

        // Advance time while in pending state - pendingTime should increase
        manualClock.advanceTime(Duration.ofSeconds(5));
        assertThat(tableTieringManager.getTablePendingTime(tableId1)).isEqualTo(5000L);

        // Request table - should transition to Tiering and pendingTime should reset to 0
        assertRequestTable(tableId1, tablePath1, 1);

        // State should be Tiering (4)
        assertThat(tableTieringManager.getTableState(tableId1))
                .isEqualTo(LakeTableTieringManager.TieringState.Tiering);

        // Simulate tiering duration — finish with UNKNOWN stats (empty commit).
        // Duration should still be updated even when no stats/data are reported.
        manualClock.advanceTime(Duration.ofSeconds(5));
        tableTieringManager.finishTableTiering(tableId1, 1, false, TieringStats.UNKNOWN);
        assertThat(tableTieringManager.getLastTieringResultField(tableId1, r -> r.tierDuration))
                .isEqualTo(5000L);

        // lastSuccessTime should be just now
        assertThat(tableTieringManager.getTableLastSuccessTime(tableId1))
                .isEqualTo(manualClock.milliseconds());

        // fileSize and recordCount should be null (mapped to -1) when not reported
        assertThat(tableTieringManager.getLastTieringResultField(tableId1, r -> r.fileSize))
                .isEqualTo(-1L);
        assertThat(tableTieringManager.getLastTieringResultField(tableId1, r -> r.recordCount))
                .isEqualTo(-1L);

        // State should be Scheduled (2) after finish
        assertThat(tableTieringManager.getTableState(tableId1))
                .isEqualTo(LakeTableTieringManager.TieringState.Scheduled);

        // Advance time to make lastSuccessAge increase
        manualClock.advanceTime(Duration.ofSeconds(3));
        long lastSuccessAge =
                manualClock.milliseconds() - tableTieringManager.getTableLastSuccessTime(tableId1);
        assertThat(lastSuccessAge).isEqualTo(3000L);

        // Request again and finish with valid stats
        manualClock.advanceTime(Duration.ofSeconds(7));
        assertRequestTable(tableId1, tablePath1, 2);
        manualClock.advanceTime(Duration.ofSeconds(4));
        long expectedFileSize = 1024L * 1024L;
        long expectedRecordCount = 500L;
        tableTieringManager.finishTableTiering(
                tableId1, 2, false, new TieringStats(expectedFileSize, expectedRecordCount));

        // fileSize and recordCount should reflect the reported stats
        assertThat(tableTieringManager.getLastTieringResultField(tableId1, r -> r.fileSize))
                .isEqualTo(expectedFileSize);
        assertThat(tableTieringManager.getLastTieringResultField(tableId1, r -> r.recordCount))
                .isEqualTo(expectedRecordCount);
        // duration of the second round should be 4s
        assertThat(tableTieringManager.getLastTieringResultField(tableId1, r -> r.tierDuration))
                .isEqualTo(4000L);

        // Request again and report failure — stats should remain from last successful tiering
        manualClock.advanceTime(Duration.ofSeconds(10));
        assertRequestTable(tableId1, tablePath1, 3);
        tableTieringManager.reportTieringFail(tableId1, 3);

        // Failures should increment
        assertThat(tableTieringManager.getTableFailureCount(tableId1)).isEqualTo(1L);

        // fileSize and recordCount should remain unchanged after failure
        assertThat(tableTieringManager.getLastTieringResultField(tableId1, r -> r.fileSize))
                .isEqualTo(expectedFileSize);
        assertThat(tableTieringManager.getLastTieringResultField(tableId1, r -> r.recordCount))
                .isEqualTo(expectedRecordCount);

        // State should be Pending (3) after failure
        assertThat(tableTieringManager.getTableState(tableId1))
                .isEqualTo(LakeTableTieringManager.TieringState.Pending);

        // After failure, table re-enters pending state, pendingTime should be 0 initially
        assertThat(tableTieringManager.getTablePendingTime(tableId1)).isEqualTo(0L);

        // Advance time - pendingTime should increase from failure time
        manualClock.advanceTime(Duration.ofSeconds(3));
        assertThat(tableTieringManager.getTablePendingTime(tableId1)).isEqualTo(3000L);
    }

    @Test
    void testForceFinishTableTieringImmediatelyRePending() {
        long tableId1 = 1L;
        TablePath tablePath1 = TablePath.of("db", "table1");
        TableInfo tableInfo1 = createTableInfo(tableId1, tablePath1, Duration.ofSeconds(10));
        tableTieringManager.addNewLakeTable(tableInfo1);
        manualClock.advanceTime(Duration.ofSeconds(10));
        // check requested table
        assertRequestTable(tableId1, tablePath1, 1);

        // request table should return null since the table is tiering
        assertThat(tableTieringManager.requestTable()).isNull();

        // mock lake tiering force finish (e.g., due to exceeding tiering duration)
        tableTieringManager.finishTableTiering(tableId1, 1, true, TieringStats.UNKNOWN);

        // a repeated forced completion uses the old epoch and must still be fenced
        assertThatThrownBy(
                        () ->
                                tableTieringManager.finishTableTiering(
                                        tableId1, 1, true, TieringStats.UNKNOWN))
                .isInstanceOf(FencedTieringEpochException.class)
                .hasMessage(
                        "The tiering epoch %d is not match current epoch %d in coordinator for table %d.",
                        1, 2, tableId1);

        // should immediately be re-pending and can be requested again without waiting
        assertRequestTable(tableId1, tablePath1, 2);

        // verify it can be requested again immediately after force finish
        // request table should return null since the table is tiering
        assertThat(tableTieringManager.requestTable()).isNull();
    }

    @Test
    void testRequestTableRoutesByTieringGroup() {
        long realtimeTableId = 1L;
        TablePath realtimePath = TablePath.of("db", "realtime_table");
        tableTieringManager.addNewLakeTable(
                createTableInfo(realtimeTableId, realtimePath, Duration.ofSeconds(10), "realtime"));
        long defaultTableId = 2L;
        TablePath defaultPath = TablePath.of("db", "default_table");
        tableTieringManager.addNewLakeTable(
                createTableInfo(defaultTableId, defaultPath, Duration.ofSeconds(10), null));

        manualClock.advanceTime(Duration.ofSeconds(10));
        waitUntil(
                () -> tableTieringManager.getPendingTablesCount() == 2,
                Duration.ofSeconds(10),
                "Wait for tables to enter pending state timeout");

        // a service without a group only receives default-group tables
        assertThat(tableTieringManager.requestTable())
                .isEqualTo(new LakeTieringTableInfo(defaultTableId, defaultPath, 1));
        assertThat(tableTieringManager.requestTable()).isNull();

        // only the service subscribed to the group receives the realtime table
        assertThat(tableTieringManager.requestTable(Collections.singletonList("batch"))).isNull();
        assertThat(tableTieringManager.requestTable(Collections.singletonList("realtime")))
                .isEqualTo(new LakeTieringTableInfo(realtimeTableId, realtimePath, 1));
        assertThat(tableTieringManager.requestTable(Collections.singletonList("realtime")))
                .isNull();
        assertThat(tableTieringManager.getPendingTablesCount()).isZero();
    }

    @Test
    void testRequestTablePrefersEarlierSubscribedGroups() {
        long batchTableId = 1L;
        TablePath batchPath = TablePath.of("db", "batch_table");
        tableTieringManager.addNewLakeTable(
                createTableInfo(batchTableId, batchPath, Duration.ofSeconds(10), "batch"));
        long realtimeTableId = 2L;
        TablePath realtimePath = TablePath.of("db", "realtime_table");
        tableTieringManager.addNewLakeTable(
                createTableInfo(realtimeTableId, realtimePath, Duration.ofSeconds(10), "realtime"));
        manualClock.advanceTime(Duration.ofSeconds(10));
        waitUntil(
                () -> tableTieringManager.getPendingTablesCount() == 2,
                Duration.ofSeconds(10),
                "Wait for tables to enter pending state timeout");

        List<String> subscribedGroups = Arrays.asList("realtime", "batch");
        assertThat(tableTieringManager.requestTable(subscribedGroups))
                .isEqualTo(new LakeTieringTableInfo(realtimeTableId, realtimePath, 1));
        assertThat(tableTieringManager.requestTable(subscribedGroups))
                .isEqualTo(new LakeTieringTableInfo(batchTableId, batchPath, 1));
        assertThat(tableTieringManager.requestTable(subscribedGroups)).isNull();
    }

    @Test
    void testUpdateTieringGroupMovesPendingTable() {
        long tableId = 1L;
        TablePath tablePath = TablePath.of("db", "table1");
        tableTieringManager.addNewLakeTable(
                createTableInfo(tableId, tablePath, Duration.ofSeconds(10), "realtime"));
        manualClock.advanceTime(Duration.ofSeconds(10));
        waitUntil(
                () ->
                        tableTieringManager.getTableState(tableId)
                                == LakeTableTieringManager.TieringState.Pending,
                Duration.ofSeconds(10),
                "Wait for table to enter pending state timeout");

        tableTieringManager.updateTableTieringGroup(tableId, "batch");
        assertThat(tableTieringManager.getTableTieringGroup(tableId)).isEqualTo("batch");

        assertThat(tableTieringManager.requestTable(Collections.singletonList("realtime")))
                .isNull();
        assertThat(tableTieringManager.requestTable(Collections.singletonList("batch")))
                .isEqualTo(new LakeTieringTableInfo(tableId, tablePath, 1));
    }

    @Test
    void testUpdateTieringGroupBeforePending() {
        long tableId = 1L;
        TablePath tablePath = TablePath.of("db", "table1");
        tableTieringManager.addNewLakeTable(
                createTableInfo(tableId, tablePath, Duration.ofSeconds(10), "realtime"));
        tableTieringManager.updateTableTieringGroup(tableId, "batch");

        manualClock.advanceTime(Duration.ofSeconds(10));
        waitUntil(
                () ->
                        tableTieringManager.getTableState(tableId)
                                == LakeTableTieringManager.TieringState.Pending,
                Duration.ofSeconds(10),
                "Wait for table to enter pending state timeout");
        assertThat(tableTieringManager.requestTable(Collections.singletonList("realtime")))
                .isNull();
        assertThat(tableTieringManager.requestTable(Collections.singletonList("batch")))
                .isEqualTo(new LakeTieringTableInfo(tableId, tablePath, 1));
    }

    @Test
    void testRemoveTableClearsPendingGroupEntry() {
        long tableId = 1L;
        TablePath tablePath = TablePath.of("db", "table1");
        tableTieringManager.addNewLakeTable(
                createTableInfo(tableId, tablePath, Duration.ofSeconds(10), "realtime"));
        manualClock.advanceTime(Duration.ofSeconds(10));
        waitUntil(
                () -> tableTieringManager.getPendingTablesCount() == 1,
                Duration.ofSeconds(10),
                "Wait for table to enter pending state timeout");

        tableTieringManager.removeLakeTable(tableId);
        assertThat(tableTieringManager.getPendingTablesCount()).isZero();
        assertThat(tableTieringManager.getTableTieringGroup(tableId)).isNull();
        assertThat(tableTieringManager.requestTable(Collections.singletonList("realtime")))
                .isNull();
    }

    private TableInfo createTableInfo(long tableId, TablePath tablePath, Duration freshness) {
        return createTableInfo(tableId, tablePath, freshness, null);
    }

    private TableInfo createTableInfo(
            long tableId, TablePath tablePath, Duration freshness, String tieringGroup) {
        TableDescriptor.Builder descriptorBuilder =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("c1", DataTypes.INT()).build())
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FRESHNESS, freshness)
                        .distributedBy(1);
        if (tieringGroup != null) {
            descriptorBuilder.property(ConfigOptions.TABLE_DATALAKE_TIERING_GROUP, tieringGroup);
        }
        TableDescriptor tableDescriptor = descriptorBuilder.build();

        return TableInfo.of(
                tablePath,
                tableId,
                1,
                tableDescriptor,
                remoteDataDir,
                System.currentTimeMillis(),
                System.currentTimeMillis());
    }

    private void assertRequestTable(long tableId, TablePath tablePath, long tieredEpoch) {
        LakeTieringTableInfo table =
                waitValue(
                        () -> Optional.ofNullable(tableTieringManager.requestTable()),
                        Duration.ofSeconds(10),
                        "Request tiering table timout");
        assertThat(table).isEqualTo(new LakeTieringTableInfo(tableId, tablePath, tieredEpoch));
    }
}
