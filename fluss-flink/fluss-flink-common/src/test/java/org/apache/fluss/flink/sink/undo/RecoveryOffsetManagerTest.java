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

package org.apache.fluss.flink.sink.undo;

import org.apache.fluss.client.admin.ListOffsetsResult;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.admin.ProducerOffsetsResult;
import org.apache.fluss.client.admin.RegisterResult;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.flink.sink.state.WriterState;
import org.apache.fluss.flink.sink.testutils.TestAdminAdapter;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link RecoveryOffsetManager}'s public API.
 *
 * <p>These tests use a test Admin implementation that simulates real Admin behavior to verify
 * determineRecoveryStrategy() without requiring a real Fluss cluster.
 */
public class RecoveryOffsetManagerTest {

    private static final long TABLE_ID = 1L;
    private static final TablePath TABLE_PATH = TablePath.of("test_db", "test_table");
    private static final String PRODUCER_ID = "test-producer";

    // ==================== Test Data Helpers ====================

    private static TableInfo createTableInfo(int numBuckets, boolean isPartitioned) {
        return createTableInfo(TABLE_ID, numBuckets, isPartitioned);
    }

    private static TableInfo createTableInfo(long tableId, int numBuckets, boolean isPartitioned) {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .primaryKey("id")
                        .build();

        List<String> partitionKeys =
                isPartitioned ? Collections.singletonList("pt") : Collections.emptyList();

        return new TableInfo(
                TABLE_PATH,
                tableId,
                0, // schemaId
                schema,
                Collections.emptyList(), // bucketKeys
                partitionKeys,
                numBuckets,
                new Configuration(),
                new Configuration(),
                DEFAULT_REMOTE_DATA_DIR,
                null, // comment
                System.currentTimeMillis(),
                System.currentTimeMillis());
    }

    private static RecoveryOffsetManager createManager(
            RecoveryTestAdmin admin, int subtask, int parallelism, TableInfo info) {
        long timeout = ConfigOptions.CLIENT_REQUEST_TIMEOUT.defaultValue().toMillis();
        return new RecoveryOffsetManager(
                admin, PRODUCER_ID, subtask, parallelism, 10L, 5000L, timeout, TABLE_PATH, info);
    }

    private static PartitionInfo createPartitionInfo(long partitionId, String partitionName) {
        ResolvedPartitionSpec spec = ResolvedPartitionSpec.fromPartitionValue("pt", partitionName);
        // matches the 1-bucket table used by the tests calling this helper
        return new PartitionInfo(partitionId, spec, DEFAULT_REMOTE_DATA_DIR, 1);
    }

    // ==================== FRESH_START Tests ====================

    @Test
    void testEmptyRestoredStateIsRejectedBecauseCompletenessIsUnknown() {
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 0), 0L);
        currentOffsets.put(new TableBucket(TABLE_ID, 1), 0L);

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        TableInfo tableInfo = createTableInfo(2, false);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        assertThatThrownBy(() -> manager.determineRecoveryStrategy(new ArrayList<>()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("restored")
                .hasMessageContaining("no state fragments");
        assertThat(admin.wasRegisterCalled()).isFalse();
    }

    @Test
    void testNoUndoWhenCheckpointOffsetsMatchCurrent() throws Exception {
        // Setup: checkpoint offsets match current offsets
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 0), 100L);
        currentOffsets.put(new TableBucket(TABLE_ID, 1), 200L);

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        TableInfo tableInfo = createTableInfo(2, false);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        // Checkpoint offsets match current
        Map<TableBucket, Long> checkpointOffsets = new HashMap<>(currentOffsets);
        WriterState state = WriterState.complete(TABLE_ID, checkpointOffsets);

        // Execute
        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(Collections.singletonList(state));

        // Verify
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.FRESH_START);
        assertThat(decision.needsUndoRecovery()).isFalse();
        assertThat(decision.getRecoveryOffsets())
                .containsExactlyInAnyOrderEntriesOf(checkpointOffsets);
    }

    // ==================== CHECKPOINT_RECOVERY Tests ====================

    @Test
    void testCheckpointOffsetsBehindCurrentRequireUndo() throws Exception {
        // Setup: current offsets are ahead of checkpoint
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 0), 150L);
        currentOffsets.put(new TableBucket(TABLE_ID, 1), 250L);

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        TableInfo tableInfo = createTableInfo(2, false);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        // Checkpoint offsets are behind current
        Map<TableBucket, Long> checkpointOffsets = new HashMap<>();
        checkpointOffsets.put(new TableBucket(TABLE_ID, 0), 100L);
        checkpointOffsets.put(new TableBucket(TABLE_ID, 1), 200L);
        WriterState state = WriterState.complete(TABLE_ID, checkpointOffsets);

        // Execute
        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(Collections.singletonList(state));

        // Verify
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.CHECKPOINT_RECOVERY);
        assertThat(decision.needsUndoRecovery()).isTrue();
        assertThat(decision.getRecoveryOffsets()).hasSize(2);
        assertThat(decision.getRecoveryOffsets().get(new TableBucket(TABLE_ID, 0))).isEqualTo(100L);
        assertThat(decision.getRecoveryOffsets().get(new TableBucket(TABLE_ID, 1))).isEqualTo(200L);
    }

    @Test
    void testUnionStateIsFilteredBySubtaskAssignment() throws Exception {
        // Simulates rescaling from parallelism=4 to parallelism=4 with state redistribution.
        // Previously each subtask had one unique bucket. After rescaling, Flink may redistribute
        // all 4 states to subtask 0. The manager should filter by bucket assignment and only
        // return the bucket assigned to this subtask.

        // Setup: 4 buckets, all with data ahead of checkpoint
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 0), 200L);
        currentOffsets.put(new TableBucket(TABLE_ID, 1), 300L);
        currentOffsets.put(new TableBucket(TABLE_ID, 2), 400L);
        currentOffsets.put(new TableBucket(TABLE_ID, 3), 500L);

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        TableInfo tableInfo = createTableInfo(4, false);
        // subtaskIndex=0, parallelism=4: only bucket 0 assigned (0 % 4 = 0)
        RecoveryOffsetManager manager = createManager(admin, 0, 4, tableInfo);

        // 4 distinct states from previous subtasks, each with a unique bucket
        Map<TableBucket, Long> offsets0 = new HashMap<>();
        offsets0.put(new TableBucket(TABLE_ID, 0), 100L);
        WriterState state0 = WriterState.complete(TABLE_ID, offsets0);

        Map<TableBucket, Long> offsets1 = new HashMap<>();
        offsets1.put(new TableBucket(TABLE_ID, 1), 150L);
        WriterState state1 = WriterState.complete(TABLE_ID, offsets1);

        Map<TableBucket, Long> offsets2 = new HashMap<>();
        offsets2.put(new TableBucket(TABLE_ID, 2), 200L);
        WriterState state2 = WriterState.complete(TABLE_ID, offsets2);

        Map<TableBucket, Long> offsets3 = new HashMap<>();
        offsets3.put(new TableBucket(TABLE_ID, 3), 250L);
        WriterState state3 = WriterState.complete(TABLE_ID, offsets3);

        // Execute: subtask 0 receives all 4 states after rescaling
        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(Arrays.asList(state0, state1, state2, state3));

        // Verify: only bucket 0 is assigned to subtask 0 (0 % 4 = 0)
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.CHECKPOINT_RECOVERY);
        assertThat(decision.needsUndoRecovery()).isTrue();
        assertThat(decision.getRecoveryOffsets()).hasSize(1);
        assertThat(decision.getRecoveryOffsets()).containsKey(new TableBucket(TABLE_ID, 0));
        assertThat(decision.getRecoveryOffsets().get(new TableBucket(TABLE_ID, 0))).isEqualTo(100L);
    }

    @Test
    void testV2MissingLiveBucketUsesZeroBaseline() throws Exception {
        // Setup: bucket 1 has data but not in checkpoint
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 0), 100L);
        currentOffsets.put(new TableBucket(TABLE_ID, 1), 200L); // new bucket with data

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        TableInfo tableInfo = createTableInfo(2, false);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        // Checkpoint only has bucket 0
        Map<TableBucket, Long> checkpointOffsets = new HashMap<>();
        checkpointOffsets.put(new TableBucket(TABLE_ID, 0), 100L);
        WriterState state = WriterState.complete(TABLE_ID, checkpointOffsets);

        // Execute
        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(Collections.singletonList(state));

        // Verify: bucket 0 unchanged, bucket 1 needs recovery from 0
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.CHECKPOINT_RECOVERY);
        assertThat(decision.needsUndoRecovery()).isTrue();
        assertThat(decision.getRecoveryOffsets()).containsOnlyKeys(new TableBucket(TABLE_ID, 0));
        assertThat(
                        decision.getUndoOffsets()
                                .get(new TableBucket(TABLE_ID, 1))
                                .getCheckpointOffset())
                .isZero();
    }

    // ==================== PRODUCER_OFFSET_RECOVERY Tests ====================

    @Test
    void testProducerOffsetRecoveryTask0() throws Exception {
        // Setup: Task0 registers offsets, then data is written
        Map<TableBucket, Long> initialOffsets = new HashMap<>();
        initialOffsets.put(new TableBucket(TABLE_ID, 0), 100L);

        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 0), 150L); // data written after registration

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        admin.setInitialOffsetsForRegistration(initialOffsets);

        TableInfo tableInfo = createTableInfo(1, false);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        // Execute: null means no checkpoint
        RecoveryOffsetManager.RecoveryDecision decision = manager.determineRecoveryStrategy(null);

        // Verify
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.PRODUCER_OFFSET_RECOVERY);
        assertThat(decision.needsUndoRecovery()).isTrue();
        assertThat(decision.getRecoveryOffsets()).hasSize(1);
        assertThat(decision.getRecoveryOffsets().get(new TableBucket(TABLE_ID, 0))).isEqualTo(100L);

        // Verify Task0 registered offsets
        assertThat(admin.wasRegisterCalled()).isTrue();
    }

    @Test
    void testProducerOffsetRecoveryNonTask0() throws Exception {
        // Setup: Non-Task0 should poll for offsets registered by Task0
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 0), 150L);
        currentOffsets.put(new TableBucket(TABLE_ID, 1), 250L);

        // Pre-registered offsets (simulating Task0 already registered)
        Map<TableBucket, Long> registeredOffsets = new HashMap<>();
        registeredOffsets.put(new TableBucket(TABLE_ID, 0), 100L);
        registeredOffsets.put(new TableBucket(TABLE_ID, 1), 200L);

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        admin.setPreRegisteredOffsets(registeredOffsets);

        TableInfo tableInfo = createTableInfo(2, false);
        // subtaskIndex=1, parallelism=2: bucket 1 assigned
        RecoveryOffsetManager manager = createManager(admin, 1, 2, tableInfo);

        // Execute
        RecoveryOffsetManager.RecoveryDecision decision = manager.determineRecoveryStrategy(null);

        // Verify: non-Task0 should NOT call register
        assertThat(admin.wasRegisterCalled()).isFalse();
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.PRODUCER_OFFSET_RECOVERY);
        assertThat(decision.needsUndoRecovery()).isTrue();
        // Only bucket 1 assigned to subtask 1
        assertThat(decision.getRecoveryOffsets()).hasSize(1);
        assertThat(decision.getRecoveryOffsets().get(new TableBucket(TABLE_ID, 1))).isEqualTo(200L);
    }

    @Test
    void testProducerOffsetsAreRetainedWhenNoUndoIsNeeded() throws Exception {
        // Setup: registered offsets match current (no writes after registration)
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 0), 100L);
        currentOffsets.put(new TableBucket(TABLE_ID, 1), 200L);

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        admin.setInitialOffsetsForRegistration(currentOffsets);

        TableInfo tableInfo = createTableInfo(2, false);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        // Execute
        RecoveryOffsetManager.RecoveryDecision decision = manager.determineRecoveryStrategy(null);

        // Verify: no change needed
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.FRESH_START);
        assertThat(decision.needsUndoRecovery()).isFalse();
        assertThat(decision.getRecoveryOffsets())
                .as("the complete producer baseline must survive even when no Undo is needed")
                .containsExactlyInAnyOrderEntriesOf(currentOffsets);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void testProducerOffsetsForAnotherTableFailBeforeUndo(int subtaskIndex) {
        Map<TableBucket, Long> currentOffsets =
                Collections.singletonMap(new TableBucket(TABLE_ID, 0), 20L);
        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        admin.setPreRegisteredOffsets(
                Collections.singletonMap(new TableBucket(TABLE_ID + 1, 0), 10L));
        RecoveryOffsetManager manager =
                createManager(admin, subtaskIndex, 2, createTableInfo(1, false));

        assertThatThrownBy(() -> manager.determineRecoveryStrategy(null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(PRODUCER_ID)
                .hasMessageContaining(TABLE_PATH.toString())
                .hasMessageContaining("ID " + TABLE_ID)
                .hasMessageContaining("distinct sink.producer-id");
        assertThat(admin.wasRegisterCalled()).isEqualTo(subtaskIndex == 0);
    }

    @Test
    void testProducerSnapshotContainingMultipleTablesRetainsCurrentTable() throws Exception {
        TableBucket bucket = new TableBucket(TABLE_ID, 0);
        Map<TableBucket, Long> currentOffsets = Collections.singletonMap(bucket, 20L);
        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        Map<TableBucket, Long> producerOffsets = new HashMap<>();
        producerOffsets.put(bucket, 10L);
        producerOffsets.put(new TableBucket(TABLE_ID + 1, 0), 15L);
        admin.setPreRegisteredOffsets(producerOffsets);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(1, false));

        RecoveryOffsetManager.RecoveryDecision decision = manager.determineRecoveryStrategy(null);

        assertThat(decision.getRecoveryOffsets())
                .containsExactlyEntriesOf(Collections.singletonMap(bucket, 10L));
        assertThat(decision.getUndoOffsets()).containsOnlyKeys(bucket);
        assertThat(decision.getUndoOffsets().get(bucket).getCheckpointOffset()).isEqualTo(10L);
    }

    @Test
    void testEmptyPartitionedProducerSnapshotIsAllowed() throws Exception {
        RecoveryTestAdmin admin = new RecoveryTestAdmin(Collections.emptyMap());
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(1, true));

        RecoveryOffsetManager.RecoveryDecision decision = manager.determineRecoveryStrategy(null);

        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.FRESH_START);
        assertThat(decision.getRecoveryOffsets()).isEmpty();
        assertThat(decision.needsUndoRecovery()).isFalse();
    }

    @Test
    void testEmptyProducerSnapshotUsesZeroForNewPartition() throws Exception {
        TableBucket bucket = new TableBucket(TABLE_ID, 1L, 0);
        RecoveryTestAdmin admin = new RecoveryTestAdmin(Collections.singletonMap(bucket, 20L));
        admin.setPartitions(Collections.singletonList(createPartitionInfo(1L, "p1")));
        admin.setPreRegisteredOffsets(Collections.emptyMap());
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(1, true));

        RecoveryOffsetManager.RecoveryDecision decision = manager.determineRecoveryStrategy(null);

        assertThat(decision.getRecoveryOffsets()).isEmpty();
        assertThat(decision.getUndoOffsets()).containsOnlyKeys(bucket);
        assertThat(decision.getUndoOffsets().get(bucket).getCheckpointOffset()).isZero();
        assertThat(decision.getUndoOffsets().get(bucket).getLogEndOffset()).isEqualTo(20L);
    }

    @Test
    void testCheckpointRecoveryDoesNotReadCollidingProducerOffsets() throws Exception {
        TableBucket bucket = new TableBucket(TABLE_ID, 0);
        RecoveryTestAdmin admin = new RecoveryTestAdmin(Collections.singletonMap(bucket, 20L));
        admin.setPreRegisteredOffsets(
                Collections.singletonMap(new TableBucket(TABLE_ID + 1, 0), 10L));
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(1, false));

        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(
                        Collections.singletonList(
                                WriterState.complete(
                                        TABLE_ID, Collections.singletonMap(bucket, 15L))));

        assertThat(decision.getRecoveryOffsets())
                .containsExactlyEntriesOf(Collections.singletonMap(bucket, 15L));
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.CHECKPOINT_RECOVERY);
        assertThat(admin.wasRegisterCalled()).isFalse();
    }

    @Test
    void testRecoveryOffsetsRetainBucketsOutsideUndoWorkSet() throws Exception {
        TableBucket unchangedBucket = new TableBucket(TABLE_ID, 0);
        TableBucket changedBucket = new TableBucket(TABLE_ID, 1);

        Map<TableBucket, Long> checkpointOffsets = new HashMap<>();
        checkpointOffsets.put(unchangedBucket, 100L);
        checkpointOffsets.put(changedBucket, 200L);

        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(unchangedBucket, 100L);
        currentOffsets.put(changedBucket, 260L);

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(2, false));

        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(
                        Collections.singletonList(
                                WriterState.complete(TABLE_ID, checkpointOffsets)));

        assertThat(decision.getRecoveryOffsets())
                .as("the next checkpoint baseline must retain changed and unchanged buckets")
                .containsExactlyInAnyOrderEntriesOf(checkpointOffsets);
        assertThat(decision.getUndoOffsets()).containsOnlyKeys(changedBucket);
        assertThat(decision.getUndoOffsets().get(changedBucket).getCheckpointOffset())
                .isEqualTo(200L);
        assertThat(decision.getUndoOffsets().get(changedBucket).getLogEndOffset()).isEqualTo(260L);
    }

    @Test
    void testSparseV1StateUsesZeroForMissingBucket() throws Exception {
        TableBucket missingBucket = new TableBucket(TABLE_ID, 0);
        TableBucket knownBucket = new TableBucket(TABLE_ID, 1);

        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(missingBucket, 1_000_000L);
        currentOffsets.put(knownBucket, 260L);

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(2, false));

        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(
                        Collections.singletonList(
                                new WriterState(Collections.singletonMap(knownBucket, 260L))));

        assertThat(decision.getRecoveryOffsets()).containsOnlyKeys(knownBucket);
        assertThat(decision.getRecoveryOffsets().get(knownBucket)).isEqualTo(260L);
        assertThat(decision.getUndoOffsets()).containsOnlyKeys(missingBucket);
        assertThat(decision.getUndoOffsets().get(missingBucket).getCheckpointOffset()).isZero();
        assertThat(decision.getUndoOffsets().get(missingBucket).getLogEndOffset())
                .isEqualTo(1_000_000L);
        assertThat(admin.wasRegisterCalled()).isFalse();
    }

    @Test
    void testV1OffsetsAreRetainedWhenNoUndoIsNeeded() throws Exception {
        TableBucket bucket = new TableBucket(TABLE_ID, 0);
        Map<TableBucket, Long> offsets = Collections.singletonMap(bucket, 260L);
        RecoveryTestAdmin admin = new RecoveryTestAdmin(offsets);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(1, false));

        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(
                        Collections.singletonList(new WriterState(offsets)));

        assertThat(decision.getRecoveryOffsets()).containsOnlyKeys(bucket);
        assertThat(decision.getRecoveryOffsets().get(bucket)).isEqualTo(260L);
        assertThat(decision.needsUndoRecovery()).isFalse();
    }

    @Test
    void testMixedV1AndV2FragmentsFail() {
        TableBucket bucket = new TableBucket(TABLE_ID, 0);
        Map<TableBucket, Long> offsets = Collections.singletonMap(bucket, 10L);
        RecoveryTestAdmin admin = new RecoveryTestAdmin(offsets);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(1, false));

        assertThatThrownBy(
                        () ->
                                manager.determineRecoveryStrategy(
                                        Arrays.asList(
                                                new WriterState(offsets),
                                                WriterState.complete(TABLE_ID, offsets))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("mixed")
                .hasMessageContaining("V1")
                .hasMessageContaining("V2");
    }

    @Test
    void testConflictingFragmentOffsetsFail() {
        TableBucket bucket = new TableBucket(TABLE_ID, 0);
        Map<TableBucket, Long> first = Collections.singletonMap(bucket, 10L);
        Map<TableBucket, Long> second = Collections.singletonMap(bucket, 20L);
        RecoveryTestAdmin admin = new RecoveryTestAdmin(second);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(1, false));

        assertThatThrownBy(
                        () ->
                                manager.determineRecoveryStrategy(
                                        Arrays.asList(
                                                WriterState.complete(TABLE_ID, first),
                                                WriterState.complete(TABLE_ID, second))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Conflicting")
                .hasMessageContaining(bucket.toString())
                .hasMessageContaining("10")
                .hasMessageContaining("20");
    }

    @Test
    void testV2EmptyMarkerWithMismatchedTableIdFails() {
        TableBucket bucket = new TableBucket(TABLE_ID, 0);
        RecoveryTestAdmin admin = new RecoveryTestAdmin(Collections.singletonMap(bucket, 0L));
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(1, false));

        assertThatThrownBy(
                        () ->
                                manager.determineRecoveryStrategy(
                                        Collections.singletonList(
                                                WriterState.complete(
                                                        TABLE_ID + 1, Collections.emptyMap()))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("table ID")
                .hasMessageContaining(String.valueOf(TABLE_ID + 1));
    }

    @Test
    void testMissingLatestOffsetFailsRecovery() {
        RecoveryTestAdmin admin = new RecoveryTestAdmin(new HashMap<>());
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(1, false));

        assertThatThrownBy(
                        () ->
                                manager.determineRecoveryStrategy(
                                        Collections.singletonList(
                                                WriterState.complete(
                                                        TABLE_ID, Collections.emptyMap()))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("latest offset")
                .hasMessageContaining("missing");
    }

    // ==================== Sharding Tests ====================

    @Test
    void testRecoveryOffsetsAreFilteredBySubtaskAssignment() throws Exception {
        // Setup: 3 buckets, parallelism 3
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 0), 150L);
        currentOffsets.put(new TableBucket(TABLE_ID, 1), 250L);
        currentOffsets.put(new TableBucket(TABLE_ID, 2), 350L);

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        TableInfo tableInfo = createTableInfo(3, false);
        // subtask 0 with parallelism 3: only bucket 0 assigned (0 % 3 = 0)
        RecoveryOffsetManager manager = createManager(admin, 0, 3, tableInfo);

        Map<TableBucket, Long> checkpointOffsets = new HashMap<>();
        checkpointOffsets.put(new TableBucket(TABLE_ID, 0), 100L);
        checkpointOffsets.put(new TableBucket(TABLE_ID, 1), 200L);
        checkpointOffsets.put(new TableBucket(TABLE_ID, 2), 300L);
        WriterState state = WriterState.complete(TABLE_ID, checkpointOffsets);

        // Execute
        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(Collections.singletonList(state));

        // Verify: only bucket 0 in recovery offsets
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.CHECKPOINT_RECOVERY);
        assertThat(decision.needsUndoRecovery()).isTrue();
        assertThat(decision.getRecoveryOffsets()).hasSize(1);
        assertThat(decision.getRecoveryOffsets()).containsKey(new TableBucket(TABLE_ID, 0));
        assertThat(decision.getRecoveryOffsets().get(new TableBucket(TABLE_ID, 0))).isEqualTo(100L);
    }

    @Test
    void testSubtaskWithNoAssignedBucketsReturnsEmptyDecision() throws Exception {
        // Setup: 2 buckets, parallelism 4 -> subtask 2 and 3 have no buckets
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 0), 100L);
        currentOffsets.put(new TableBucket(TABLE_ID, 1), 200L);

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        TableInfo tableInfo = createTableInfo(2, false);
        // subtask 2 with parallelism 4: no buckets assigned
        RecoveryOffsetManager manager = createManager(admin, 2, 4, tableInfo);

        Map<TableBucket, Long> checkpointOffsets = new HashMap<>();
        checkpointOffsets.put(new TableBucket(TABLE_ID, 0), 50L);
        checkpointOffsets.put(new TableBucket(TABLE_ID, 1), 100L);
        WriterState state = WriterState.complete(TABLE_ID, checkpointOffsets);

        // Execute
        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(Collections.singletonList(state));

        // Verify
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.FRESH_START);
        assertThat(decision.needsUndoRecovery()).isFalse();
        assertThat(decision.getRecoveryOffsets()).isEmpty();
    }

    // ==================== Partitioned Table Tests ====================

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPartitionDroppedDuringOffsetLookup(boolean checkpoint) throws Exception {
        TableBucket live = new TableBucket(TABLE_ID, 2L, 0);
        Map<TableBucket, Long> baseline = new HashMap<>();
        baseline.put(new TableBucket(TABLE_ID, 1L, 0), 50L);
        baseline.put(live, 100L);
        RecoveryTestAdmin admin = new RecoveryTestAdmin(Collections.singletonMap(live, 150L));
        admin.setPartitions(
                Arrays.asList(createPartitionInfo(1L, "p1"), createPartitionInfo(2L, "p2")));
        admin.dropPartitionFailure =
                checkpoint
                        ? new UnknownTableOrBucketException("p1")
                        : new PartitionNotExistException("p1");
        admin.setInitialOffsetsForRegistration(baseline);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(1, true));
        WriterState state = WriterState.complete(TABLE_ID, baseline);
        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(
                        checkpoint ? Collections.singletonList(state) : null);
        assertThat(decision.getRecoveryOffsets()).isEqualTo(Collections.singletonMap(live, 100L));
        assertThat(decision.getUndoOffsets()).containsOnlyKeys(live);
    }

    @Test
    void testMissingPartitionErrorForLivePartitionFailsRecovery() {
        Map<TableBucket, Long> baseline =
                Collections.singletonMap(new TableBucket(TABLE_ID, 1L, 0), 50L);
        RecoveryTestAdmin admin = new RecoveryTestAdmin(baseline);
        admin.setPartitions(Collections.singletonList(createPartitionInfo(1L, "p1")));
        admin.setListOffsetsFailure(new PartitionNotExistException("p1"));
        RecoveryOffsetManager manager = createManager(admin, 0, 1, createTableInfo(1, true));
        WriterState state = WriterState.complete(TABLE_ID, baseline);
        assertThatThrownBy(
                        () -> manager.determineRecoveryStrategy(Collections.singletonList(state)))
                .hasRootCauseInstanceOf(PartitionNotExistException.class);
    }

    @Test
    void testPartitionedRecoveryRetainsOffsetsForLivePartitions() throws Exception {
        // Setup: partitioned table with 2 partitions
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 1L, 0), 150L);
        currentOffsets.put(new TableBucket(TABLE_ID, 2L, 0), 250L);

        List<PartitionInfo> partitions =
                Arrays.asList(createPartitionInfo(1L, "p1"), createPartitionInfo(2L, "p2"));

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        admin.setPartitions(partitions);

        TableInfo tableInfo = createTableInfo(1, true);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        Map<TableBucket, Long> checkpointOffsets = new HashMap<>();
        checkpointOffsets.put(new TableBucket(TABLE_ID, 1L, 0), 100L);
        checkpointOffsets.put(new TableBucket(TABLE_ID, 2L, 0), 200L);
        WriterState state = WriterState.complete(TABLE_ID, checkpointOffsets);

        // Execute
        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(Collections.singletonList(state));

        // Verify
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.CHECKPOINT_RECOVERY);
        assertThat(decision.needsUndoRecovery()).isTrue();
        assertThat(decision.getRecoveryOffsets()).hasSize(2);
        assertThat(decision.getRecoveryOffsets().get(new TableBucket(TABLE_ID, 1L, 0)))
                .isEqualTo(100L);
        assertThat(decision.getRecoveryOffsets().get(new TableBucket(TABLE_ID, 2L, 0)))
                .isEqualTo(200L);
    }

    @Test
    void testNewPartitionUsesZeroAsRecoveryOffset() throws Exception {
        // Setup: partition 2 is new (not in checkpoint)
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 1L, 0), 100L);
        currentOffsets.put(new TableBucket(TABLE_ID, 2L, 0), 200L); // new partition

        List<PartitionInfo> partitions =
                Arrays.asList(createPartitionInfo(1L, "p1"), createPartitionInfo(2L, "p2"));

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        admin.setPartitions(partitions);

        TableInfo tableInfo = createTableInfo(1, true);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        // Checkpoint only has partition 1
        Map<TableBucket, Long> checkpointOffsets = new HashMap<>();
        checkpointOffsets.put(new TableBucket(TABLE_ID, 1L, 0), 100L);
        WriterState state = WriterState.complete(TABLE_ID, checkpointOffsets);

        // Execute
        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(Collections.singletonList(state));

        // Verify: partition 1 unchanged, partition 2 needs recovery from 0
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.CHECKPOINT_RECOVERY);
        assertThat(decision.needsUndoRecovery()).isTrue();
        assertThat(decision.getRecoveryOffsets())
                .containsOnlyKeys(new TableBucket(TABLE_ID, 1L, 0));
        assertThat(
                        decision.getUndoOffsets()
                                .get(new TableBucket(TABLE_ID, 2L, 0))
                                .getCheckpointOffset())
                .isZero();
    }

    @Test
    void testPartitionedTableProducerOffsetRecoveryTask0() throws Exception {
        // Setup: Task0 registers offsets for partitioned table, then data is written
        Map<TableBucket, Long> initialOffsets = new HashMap<>();
        initialOffsets.put(new TableBucket(TABLE_ID, 1L, 0), 100L);
        initialOffsets.put(new TableBucket(TABLE_ID, 2L, 0), 200L);

        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(
                new TableBucket(TABLE_ID, 1L, 0), 150L); // data written after registration
        currentOffsets.put(new TableBucket(TABLE_ID, 2L, 0), 250L);

        List<PartitionInfo> partitions =
                Arrays.asList(createPartitionInfo(1L, "p1"), createPartitionInfo(2L, "p2"));

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        admin.setPartitions(partitions);
        admin.setInitialOffsetsForRegistration(initialOffsets);

        TableInfo tableInfo = createTableInfo(1, true);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        // Execute: null means no checkpoint (producer offset recovery)
        RecoveryOffsetManager.RecoveryDecision decision = manager.determineRecoveryStrategy(null);

        // Verify
        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.PRODUCER_OFFSET_RECOVERY);
        assertThat(decision.needsUndoRecovery()).isTrue();
        assertThat(decision.getRecoveryOffsets()).hasSize(2);
        assertThat(decision.getRecoveryOffsets().get(new TableBucket(TABLE_ID, 1L, 0)))
                .isEqualTo(100L);
        assertThat(decision.getRecoveryOffsets().get(new TableBucket(TABLE_ID, 2L, 0)))
                .isEqualTo(200L);

        // Verify Task0 registered offsets
        assertThat(admin.wasRegisterCalled()).isTrue();
    }

    // ==================== Error Handling Tests ====================

    @Test
    void testCheckpointFromRecreatedTableIsRejected() throws Exception {
        // Simulates: savepoint → drop table → re-create table → restore from savepoint.
        // The checkpoint state contains buckets with the old table ID (TABLE_ID=1),
        // but the re-created table has a new table ID (NEW_TABLE_ID=999).
        long oldTableId = TABLE_ID;
        long newTableId = 999L;

        // Setup: re-created table with new tableId, current offsets are 0 (fresh table)
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(newTableId, 0), 0L);

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        // Use the package-private constructor to set the new tableId directly
        RecoveryOffsetManager manager =
                createManager(admin, 0, 1, createTableInfo(newTableId, 1, false));

        // Checkpoint state from before table was dropped (old tableId)
        Map<TableBucket, Long> checkpointOffsets = new HashMap<>();
        checkpointOffsets.put(new TableBucket(oldTableId, 0), 100L);
        WriterState state = WriterState.complete(oldTableId, checkpointOffsets);

        // Execute & Verify: should detect table re-creation and throw
        assertThatThrownBy(
                        () -> manager.determineRecoveryStrategy(Collections.singletonList(state)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("table ID")
                .hasMessageContaining(String.valueOf(oldTableId))
                .hasMessageContaining(String.valueOf(newTableId));
    }

    @Test
    void testRecoveryOffsetAheadOfCurrentOffsetFails() throws Exception {
        // Setup: checkpoint offset > current offset (data loss)
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 0), 50L); // current < checkpoint

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        TableInfo tableInfo = createTableInfo(1, false);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        Map<TableBucket, Long> checkpointOffsets = new HashMap<>();
        checkpointOffsets.put(new TableBucket(TABLE_ID, 0), 100L); // checkpoint > current
        WriterState state = WriterState.complete(TABLE_ID, checkpointOffsets);

        // Execute & Verify
        assertThatThrownBy(
                        () -> manager.determineRecoveryStrategy(Collections.singletonList(state)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Data inconsistency");
    }

    @Test
    void testListOffsetsFailureThrowsException() throws Exception {
        // Setup: Admin throws exception on listOffsets
        RecoveryTestAdmin admin = new RecoveryTestAdmin(new HashMap<>());
        admin.setListOffsetsFailure(new RuntimeException("Connection failed"));

        TableInfo tableInfo = createTableInfo(1, false);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        Map<TableBucket, Long> checkpointOffsets = new HashMap<>();
        checkpointOffsets.put(new TableBucket(TABLE_ID, 0), 100L);
        WriterState state = WriterState.complete(TABLE_ID, checkpointOffsets);

        // Execute & Verify
        assertThatThrownBy(
                        () -> manager.determineRecoveryStrategy(Collections.singletonList(state)))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(RuntimeException.class)
                .hasMessageContaining("Connection failed");
    }

    @Test
    void testListPartitionInfosFailureThrowsException() throws Exception {
        // Setup: Admin throws exception on listPartitionInfos
        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        currentOffsets.put(new TableBucket(TABLE_ID, 1L, 0), 100L);

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        admin.setListPartitionInfosFailure(new RuntimeException("Partition lookup failed"));

        TableInfo tableInfo = createTableInfo(1, true);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        Map<TableBucket, Long> checkpointOffsets = new HashMap<>();
        checkpointOffsets.put(new TableBucket(TABLE_ID, 1L, 0), 50L);
        WriterState state = WriterState.complete(TABLE_ID, checkpointOffsets);

        // Execute & Verify
        assertThatThrownBy(
                        () -> manager.determineRecoveryStrategy(Collections.singletonList(state)))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(RuntimeException.class)
                .hasMessageContaining("Partition lookup failed");
    }

    // ==================== cleanupOffsets Tests ====================

    @Test
    void testCleanupOffsetsTask0() {
        // Setup
        RecoveryTestAdmin admin = new RecoveryTestAdmin(new HashMap<>());
        TableInfo tableInfo = createTableInfo(1, false);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        // Execute
        manager.cleanupOffsets();

        // Verify: Task0 should call deleteProducerOffsets
        assertThat(admin.wasDeleteCalled()).isTrue();
        assertThat(admin.getDeletedProducerId()).isEqualTo(PRODUCER_ID);
    }

    @Test
    void testCleanupOffsetsNonTask0() {
        // Setup
        RecoveryTestAdmin admin = new RecoveryTestAdmin(new HashMap<>());
        TableInfo tableInfo = createTableInfo(1, false);
        // subtaskIndex=1 (non-Task0)
        RecoveryOffsetManager manager = createManager(admin, 1, 2, tableInfo);

        // Execute
        manager.cleanupOffsets();

        // Verify: non-Task0 should NOT call deleteProducerOffsets
        assertThat(admin.wasDeleteCalled()).isFalse();
    }

    @Test
    void testCheckpointRecoveryEnumeratesPerPartitionBucketCount() throws Exception {
        // Two partitions with different bucketCount: partition 1 has 2 buckets (old,
        // pre-ALTER), partition 2 has 4 buckets (new, post-ALTER). If getAllBuckets used the
        // table-level count for both, the old partition would spuriously enumerate buckets 2/3 or
        // the new partition would be truncated.
        long oldPartitionId = 1L;
        long newPartitionId = 2L;
        int oldBucketCount = 2;
        int newBucketCount = 4;

        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        for (int b = 0; b < oldBucketCount; b++) {
            currentOffsets.put(new TableBucket(TABLE_ID, oldPartitionId, b), 200L);
        }
        for (int b = 0; b < newBucketCount; b++) {
            currentOffsets.put(new TableBucket(TABLE_ID, newPartitionId, b), 200L);
        }

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        admin.setPartitions(
                Arrays.asList(
                        createPartitionInfoWithBucketCount(oldPartitionId, "old", oldBucketCount),
                        createPartitionInfoWithBucketCount(newPartitionId, "new", newBucketCount)));
        // Table-level bucket count is 4 (post-ALTER). Old partition must be enumerated at 2.
        TableInfo tableInfo = createTableInfo(4, true);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        Map<TableBucket, Long> chkOffsets = new HashMap<>();
        for (Map.Entry<TableBucket, Long> e : currentOffsets.entrySet()) {
            chkOffsets.put(e.getKey(), 100L);
        }
        WriterState state = new WriterState(chkOffsets);

        RecoveryOffsetManager.RecoveryDecision decision =
                manager.determineRecoveryStrategy(Collections.singleton(state));

        assertThat(decision.getStrategy())
                .isEqualTo(RecoveryOffsetManager.RecoveryStrategy.CHECKPOINT_RECOVERY);
        assertThat(decision.getUndoOffsets()).hasSize(oldBucketCount + newBucketCount);
        for (int b = 0; b < oldBucketCount; b++) {
            assertThat(decision.getUndoOffsets())
                    .as("old partition bucket %d must be in decision", b)
                    .containsKey(new TableBucket(TABLE_ID, oldPartitionId, b));
        }
        for (int b = 0; b < newBucketCount; b++) {
            assertThat(decision.getUndoOffsets())
                    .as("new partition bucket %d must be in decision", b)
                    .containsKey(new TableBucket(TABLE_ID, newPartitionId, b));
        }
        assertThat(decision.getUndoOffsets())
                .doesNotContainKey(new TableBucket(TABLE_ID, oldPartitionId, 2))
                .doesNotContainKey(new TableBucket(TABLE_ID, oldPartitionId, 3));
    }

    @Test
    void testProducerOffsetRegistrationUsesPerPartitionBucketCount() throws Exception {
        // Empty checkpoint on Task0 → registerCurrentOffsets writes ALL buckets it enumerates.
        // fetchAllBucketOffsets must enumerate each partition using its own bucketCount so
        // the registered set is exactly the union of per-partition [0, bucketCount) ranges.
        long oldPartitionId = 1L;
        long newPartitionId = 2L;
        int oldBucketCount = 2;
        int newBucketCount = 4;

        Map<TableBucket, Long> currentOffsets = new HashMap<>();
        long offset = 100L;
        for (int b = 0; b < oldBucketCount; b++) {
            currentOffsets.put(new TableBucket(TABLE_ID, oldPartitionId, b), offset++);
        }
        for (int b = 0; b < newBucketCount; b++) {
            currentOffsets.put(new TableBucket(TABLE_ID, newPartitionId, b), offset++);
        }

        RecoveryTestAdmin admin = new RecoveryTestAdmin(currentOffsets);
        admin.setPartitions(
                Arrays.asList(
                        createPartitionInfoWithBucketCount(oldPartitionId, "old", oldBucketCount),
                        createPartitionInfoWithBucketCount(newPartitionId, "new", newBucketCount)));
        admin.setInitialOffsetsForRegistration(currentOffsets);
        TableInfo tableInfo = createTableInfo(4, true);
        RecoveryOffsetManager manager = createManager(admin, 0, 1, tableInfo);

        // null recoveredState triggers producer-offset recovery on Task0, which internally calls
        // fetchAllBucketOffsets to build the registration map.
        manager.determineRecoveryStrategy(null);

        Map<TableBucket, Long> registered = admin.registeredOffsets;
        assertThat(registered).hasSize(oldBucketCount + newBucketCount);
        for (int b = 0; b < oldBucketCount; b++) {
            assertThat(registered).containsKey(new TableBucket(TABLE_ID, oldPartitionId, b));
        }
        for (int b = 0; b < newBucketCount; b++) {
            assertThat(registered).containsKey(new TableBucket(TABLE_ID, newPartitionId, b));
        }
        assertThat(registered)
                .doesNotContainKey(new TableBucket(TABLE_ID, oldPartitionId, 2))
                .doesNotContainKey(new TableBucket(TABLE_ID, oldPartitionId, 3));
    }

    private static PartitionInfo createPartitionInfoWithBucketCount(
            long partitionId, String partitionName, int bucketCount) {
        ResolvedPartitionSpec spec = ResolvedPartitionSpec.fromPartitionValue("pt", partitionName);
        return new PartitionInfo(partitionId, spec, DEFAULT_REMOTE_DATA_DIR, bucketCount);
    }

    // ==================== Test Admin Implementation ====================

    /**
     * A test Admin implementation that simulates real Admin behavior.
     *
     * <p>Key behaviors:
     *
     * <ul>
     *   <li>listOffsets - returns configured current offsets
     *   <li>listPartitionInfos - returns configured partitions
     *   <li>registerProducerOffsets - stores offsets atomically (simulates Task0 behavior)
     *   <li>getProducerOffsets - returns registered offsets (simulates polling)
     *   <li>deleteProducerOffsets - tracks deletion calls
     * </ul>
     */
    private static class RecoveryTestAdmin extends TestAdminAdapter {
        private RuntimeException dropPartitionFailure;
        private final Map<TableBucket, Long> currentOffsets;
        private List<PartitionInfo> partitions = new ArrayList<>();

        // For simulating registration behavior
        private Map<TableBucket, Long> initialOffsetsForRegistration;
        private Map<TableBucket, Long> preRegisteredOffsets;
        private Map<TableBucket, Long> registeredOffsets;
        private boolean registerCalled = false;

        // For simulating deletion
        private boolean deleteCalled = false;
        private String deletedProducerId;

        // For simulating failures
        private RuntimeException listOffsetsFailure;
        private RuntimeException listPartitionInfosFailure;

        RecoveryTestAdmin(Map<TableBucket, Long> currentOffsets) {
            this.currentOffsets = currentOffsets;
        }

        void setPartitions(List<PartitionInfo> partitions) {
            this.partitions = partitions;
        }

        void setInitialOffsetsForRegistration(Map<TableBucket, Long> offsets) {
            this.initialOffsetsForRegistration = offsets;
        }

        void setPreRegisteredOffsets(Map<TableBucket, Long> offsets) {
            this.preRegisteredOffsets = offsets;
        }

        void setListOffsetsFailure(RuntimeException e) {
            this.listOffsetsFailure = e;
        }

        void setListPartitionInfosFailure(RuntimeException e) {
            this.listPartitionInfosFailure = e;
        }

        boolean wasRegisterCalled() {
            return registerCalled;
        }

        boolean wasDeleteCalled() {
            return deleteCalled;
        }

        String getDeletedProducerId() {
            return deletedProducerId;
        }

        @Override
        public ListOffsetsResult listOffsets(
                TablePath tablePath, Collection<Integer> buckets, OffsetSpec offsetSpec) {
            if (listOffsetsFailure != null) {
                return createFailedListOffsetsResult(buckets, listOffsetsFailure);
            }
            return createListOffsetsResult(null, buckets);
        }

        @Override
        public ListOffsetsResult listOffsets(
                TablePath tablePath,
                String partitionName,
                Collection<Integer> buckets,
                OffsetSpec offsetSpec) {
            if (listOffsetsFailure != null) {
                return createFailedListOffsetsResult(buckets, listOffsetsFailure);
            }
            if (dropPartitionFailure != null && partitionName.equals("p1")) {
                partitions = new ArrayList<>(partitions);
                partitions.removeIf(info -> info.getPartitionName().equals(partitionName));
                return createFailedListOffsetsResult(buckets, dropPartitionFailure);
            }
            Long partitionId = findPartitionId(partitionName);
            return createListOffsetsResult(partitionId, buckets);
        }

        private Long findPartitionId(String partitionName) {
            for (PartitionInfo p : partitions) {
                if (p.getPartitionName().equals(partitionName)) {
                    return p.getPartitionId();
                }
            }
            return null;
        }

        private ListOffsetsResult createListOffsetsResult(
                Long partitionId, Collection<Integer> buckets) {
            Map<Integer, CompletableFuture<Long>> futures = new HashMap<>();
            for (Integer bucketId : buckets) {
                TableBucket tb =
                        partitionId != null
                                ? new TableBucket(TABLE_ID, partitionId, bucketId)
                                : new TableBucket(TABLE_ID, bucketId);
                if (currentOffsets.containsKey(tb)) {
                    futures.put(
                            bucketId, CompletableFuture.completedFuture(currentOffsets.get(tb)));
                }
            }
            return new ListOffsetsResult(futures);
        }

        private ListOffsetsResult createFailedListOffsetsResult(
                Collection<Integer> buckets, RuntimeException failure) {
            Map<Integer, CompletableFuture<Long>> futures = new HashMap<>();
            for (Integer bucketId : buckets) {
                CompletableFuture<Long> future = new CompletableFuture<>();
                future.completeExceptionally(failure);
                futures.put(bucketId, future);
            }
            return new ListOffsetsResult(futures);
        }

        @Override
        public CompletableFuture<List<PartitionInfo>> listPartitionInfos(TablePath tablePath) {
            if (listPartitionInfosFailure != null) {
                CompletableFuture<List<PartitionInfo>> future = new CompletableFuture<>();
                future.completeExceptionally(listPartitionInfosFailure);
                return future;
            }
            return CompletableFuture.completedFuture(partitions);
        }

        @Override
        public CompletableFuture<RegisterResult> registerProducerOffsets(
                String producerId, Map<TableBucket, Long> offsets) {
            this.registerCalled = true;
            if (preRegisteredOffsets != null) {
                return CompletableFuture.completedFuture(RegisterResult.ALREADY_EXISTS);
            }
            // Simulate atomic registration: use initialOffsetsForRegistration if set
            if (initialOffsetsForRegistration != null) {
                this.registeredOffsets = new HashMap<>(initialOffsetsForRegistration);
            } else {
                this.registeredOffsets = new HashMap<>(offsets);
            }
            return CompletableFuture.completedFuture(RegisterResult.CREATED);
        }

        @Override
        public CompletableFuture<ProducerOffsetsResult> getProducerOffsets(String producerId) {
            // Return an existing snapshot if set; registration must not overwrite it.
            // Otherwise return offsets registered by this admin
            Map<TableBucket, Long> offsets =
                    preRegisteredOffsets != null ? preRegisteredOffsets : registeredOffsets;
            if (offsets == null) {
                offsets = new HashMap<>();
            }
            Map<Long, Map<TableBucket, Long>> byTable = new HashMap<>();
            offsets.forEach(
                    (bucket, offset) ->
                            byTable.computeIfAbsent(bucket.getTableId(), ignored -> new HashMap<>())
                                    .put(bucket, offset));
            long farFutureExpiration = System.currentTimeMillis() + 3600_000L;
            return CompletableFuture.completedFuture(
                    new ProducerOffsetsResult(producerId, byTable, farFutureExpiration));
        }

        @Override
        public CompletableFuture<Void> deleteProducerOffsets(String producerId) {
            this.deleteCalled = true;
            this.deletedProducerId = producerId;
            return CompletableFuture.completedFuture(null);
        }
    }
}
