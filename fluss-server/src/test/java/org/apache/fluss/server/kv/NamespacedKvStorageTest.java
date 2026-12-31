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

package org.apache.fluss.server.kv;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.LookupLimitExceededException;
import org.apache.fluss.exception.OutOfOrderSequenceException;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordBatchBuilder;
import org.apache.fluss.record.KvRecordTestUtils;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.row.encode.KeyExcludedValueCodec;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.rpc.entity.LookupResultForBucket;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.FetchLogReadPreference;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.TabletManagerBase;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.kv.rocksdb.RocksDBKv;
import org.apache.fluss.server.kv.scan.ScannerContext;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.TestingCompletedKvSnapshotCommitter;
import org.apache.fluss.server.kv.wal.CompactedWalBuilder;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.FetchParamsBuilder;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.log.LogOffsetMetadata;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.remote.RemoteLogTestBase;
import org.apache.fluss.server.metadata.ClusterMetadata;
import org.apache.fluss.server.metadata.FixedSchemaGetter;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.DataTestUtils;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.function.ThrowingConsumer;

import io.github.fluss_contrib.rocksdb.AbstractCompactionFilter;
import io.github.fluss_contrib.rocksdb.AbstractCompactionFilterFactory;
import io.github.fluss_contrib.rocksdb.FloorSetCompactionFilter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.server.kv.SystemKvCodec.INDEX_PROGRESS_SCHEMA;
import static org.apache.fluss.server.kv.SystemKvCodec.INDEX_PROGRESS_SCHEMA_ID;
import static org.apache.fluss.server.kv.SystemKvCodec.NO_PARTITION_ID;
import static org.apache.fluss.server.testutils.KvTestUtils.readPrefix;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.InternalRowAssert.assertThatRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Namespaced KV writes, queries, and recovery through real tablet and replica fixtures. */
class NamespacedKvStorageTest extends RemoteLogTestBase {
    private TestingHoldableKvFlushScheduler holdableKvFlushScheduler;

    @Override
    public Configuration getServerConf() {
        Configuration conf = super.getServerConf();
        conf.set(ConfigOptions.SERVER_BUFFER_MEMORY_SIZE, MemorySize.parse("256kb"));
        conf.set(ConfigOptions.SERVER_BUFFER_PER_REQUEST_MEMORY_SIZE, MemorySize.parse("128kb"));
        conf.set(ConfigOptions.SERVER_BUFFER_POOL_WAIT_TIMEOUT, Duration.ofMillis(10));
        return conf;
    }

    @Override
    protected KvFlushScheduler createTestKvFlushScheduler(Configuration conf) {
        holdableKvFlushScheduler = new TestingHoldableKvFlushScheduler(conf);
        return holdableKvFlushScheduler;
    }

    private NotifyLeaderAndIsrData role(Replica replica, int epoch) {
        return new NotifyLeaderAndIsrData(
                DATA1_PHYSICAL_TABLE_PATH_PK,
                replica.getTableBucket(),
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

    private LogFormat logFormat = LogFormat.COMPACTED;

    private void registerNamespacedTable(Schema schema, KvFormat format, String... bucketKeys)
            throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_KV_FORMAT.key(), format.toString());
        properties.put(ConfigOptions.TABLE_KV_KEY_LAYOUT.key(), "NAMESPACED");
        properties.put(ConfigOptions.TABLE_LOG_FORMAT.key(), logFormat.toString());
        registerTableInZkClient(
                DATA1_TABLE_PATH_PK,
                schema,
                DATA1_TABLE_ID_PK,
                bucketKeys.length == 0
                        ? schema.getPrimaryKeyColumnNames()
                        : Arrays.asList(bucketKeys),
                properties);
    }

    private Replica makeNamespacedReplica(Schema schema, TestSnapshotContext context)
            throws Exception {
        registerNamespacedTable(schema, KvFormat.COMPACTED);
        Replica replica =
                makeReplica(
                        DATA1_PHYSICAL_TABLE_PATH_PK,
                        new TableBucket(DATA1_TABLE_ID_PK, 1),
                        true,
                        context,
                        TabletManagerBase.getTableInfo(zkClient, DATA1_TABLE_PATH_PK));
        replica.makeLeader(role(replica, INITIAL_LEADER_EPOCH));
        return replica;
    }

    private static KvSystemRecord progress(ChangeType type, int sourceBucket, Long offset) {
        return type == ChangeType.DELETE
                ? KvSystemRecord.delete(
                        KvNamespace.INDEX_PROGRESS, row(NO_PARTITION_ID, sourceBucket, offset))
                : KvSystemRecord.upsert(
                        KvNamespace.INDEX_PROGRESS, row(NO_PARTITION_ID, sourceBucket, offset));
    }

    private static byte[] progressKey(int sourceBucket) {
        return progressKey(NO_PARTITION_ID, sourceBucket);
    }

    private static byte[] progressKey(long partitionId, int sourceBucket) {
        return KvKeyLayout.NAMESPACED.encode(
                KvNamespace.INDEX_PROGRESS,
                CompactedKeyEncoder.createKeyEncoder(
                                SystemKvCodec.INDEX_PROGRESS_SCHEMA.getRowType(),
                                SystemKvCodec.INDEX_PROGRESS_SCHEMA.getPrimaryKeyColumnNames())
                        .encodeKey(row(partitionId, sourceBucket, null)));
    }

    @Test
    void testTaggedVisibilityBeforeAndAfterCompaction() throws Exception {
        KvValueLayout layout = KvValueLayout.TAGGED;
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("tag", DataTypes.BIGINT().copy(false))
                        .primaryKey("id")
                        .build();
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_KV_FORMAT.key(), KvFormat.COMPACTED.toString());
        properties.put(ConfigOptions.TABLE_KV_KEY_LAYOUT.key(), KvKeyLayout.NAMESPACED.toString());
        properties.put(ConfigOptions.TABLE_LOG_FORMAT.key(), LogFormat.COMPACTED.toString());
        properties.put(
                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                String.valueOf(layout.version()));
        registerTableInZkClient(
                DATA1_TABLE_PATH_PK,
                schema,
                DATA1_TABLE_ID_PK,
                schema.getPrimaryKeyColumnNames(),
                properties);
        Replica replica =
                makeReplica(
                        DATA1_PHYSICAL_TABLE_PATH_PK,
                        new TableBucket(DATA1_TABLE_ID_PK, 1),
                        true,
                        null,
                        TabletManagerBase.getTableInfo(zkClient, DATA1_TABLE_PATH_PK));
        AtomicBoolean hideFirst = new AtomicBoolean();
        KvValueTagSpec tagSpec =
                new KvValueTagSpec(
                        row -> row.getLong(1),
                        storedValue -> !hideFirst.get() || layout.readValueTag(storedValue) != 10L,
                        () ->
                                new AbstractCompactionFilterFactory<FloorSetCompactionFilter>() {
                                    @Override
                                    public FloorSetCompactionFilter createCompactionFilter(
                                            AbstractCompactionFilter.Context context) {
                                        return new FloorSetCompactionFilter(
                                                layout.valueTagOffset(),
                                                -1L,
                                                hideFirst.get() ? new long[] {10L} : new long[0]);
                                    }

                                    @Override
                                    public String name() {
                                        return "TestTaggedVisibility";
                                    }
                                });
        KvTablet tablet =
                kvManager.getOrCreateKv(
                        DATA1_PHYSICAL_TABLE_PATH_PK,
                        replica.getTableBucket(),
                        replica.getLogTablet(),
                        replica.getTableInfo(),
                        replica.getSchemaGetter(),
                        null,
                        null,
                        tagSpec);
        holdableKvFlushScheduler.holdFlushes();
        tablet.putAsLeader(data(replica, 1, new Object[] {1, 10L}, new Object[] {2, 20L}), null);
        byte[] hiddenKey = {0, 1};
        byte[] visibleKey = {0, 2};
        assertThat(tablet.lookupPhysicalKey(hiddenKey).isPresent()).isTrue();
        hideFirst.set(true);
        assertThat(tablet.lookupPhysicalKey(hiddenKey).isPresent()).isFalse();
        assertThat(tablet.lookupPhysicalKey(visibleKey).isPresent()).isTrue();
        LogTablet log = replica.getLogTablet();
        long end = log.localLogEndOffset();
        log.maybeIncrementHighWatermark(new LogOffsetMetadata(end));
        tablet.requestFlush(end, NOPErrorHandler.INSTANCE);
        holdableKvFlushScheduler.runHeldFlushes();
        assertThat(tablet.getFlushedLogOffset()).isEqualTo(end);
        RocksDBKv rocks = tablet.getRocksDBKv();
        assertThat(rocks.get(hiddenKey)).isNotNull();
        assertThat(tablet.lookupPhysicalKey(hiddenKey).isPresent()).isFalse();
        assertThat(tablet.multiGet(Arrays.asList(hiddenKey, visibleKey, new byte[] {0, 3})))
                .startsWith((ByteArraySlice) null)
                .endsWith((ByteArraySlice) null);
        assertThat(tablet.multiGet(Collections.singletonList(visibleKey))).doesNotContainNull();
        assertThat(tablet.prefixLookup(new byte[] {0}, 1)).hasSize(1);
        assertThat(tablet.limitScan(1)).hasSize(1);
        try (ScannerContext scan = tablet.openScan("tagged-values", -1L, 0L).getContext()) {
            assertThat(scan).isNotNull();
            assertThat(layout.readValueTag(scan.currentValue())).isEqualTo(20L);
            scan.advance();
            assertThat(scan.isValid()).isFalse();
        }
        rocks.getDb().compactRange();
        assertThat(rocks.get(hiddenKey)).isNull();
        assertThat(rocks.get(visibleKey)).isNotNull();
    }

    @Test
    void testPartitionedIndexProgressRecoveryAndCompaction() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .column("v", DataTypes.INT().copy(false))
                        .primaryKey("id", "pt")
                        .index("by_v", "v")
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("pt")
                        .distributedBy(3, "id")
                        .build()
                        .withReplicationFactor(1);
        String dir = conf.getString(ConfigOptions.REMOTE_DATA_DIR);
        TablePath path = TablePath.of("test_db_pt_idx", "orders");
        TableAssignment assignment =
                TableAssignment.builder()
                        .add(0, BucketAssignment.of(TABLET_SERVER_ID))
                        .add(1, BucketAssignment.of(TABLET_SERVER_ID))
                        .add(2, BucketAssignment.of(TABLET_SERVER_ID))
                        .build();
        TableInfo main;
        IndexTableInfo index;
        try (LakeCatalogDynamicLoader catalogs = new LakeCatalogDynamicLoader(conf, null, true)) {
            MetadataManager manager = new MetadataManager(zkClient, conf, catalogs);
            manager.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true);
            manager.createTableWithIndexes(
                    path,
                    dir,
                    descriptor,
                    null,
                    Collections.singletonMap("by_v", assignment),
                    ZkVersion.MATCH_ANY_VERSION.getVersion(),
                    false);
            main = manager.getTable(path);
            IndexRegistration reg =
                    zkClient.getIndexRegistrations(path, main.getSchema()).get("by_v");
            index = reg.toIndexTableInfo(main, "by_v").get();
        }
        Replica replica =
                makeReplica(
                        PhysicalTablePath.of(path),
                        new TableBucket(index.getTableId(), 1),
                        true,
                        null,
                        index);
        replica.makeLeader(role(replica, INITIAL_LEADER_EPOCH));
        holdableKvFlushScheduler.holdFlushes();
        put(
                replica,
                data(replica, 1),
                KvSystemRecord.upsert(KvNamespace.INDEX_PROGRESS, row(10L, 1, 100L)),
                KvSystemRecord.upsert(KvNamespace.INDEX_PROGRESS, row(20L, 1, 200L)));
        replica.getLogTablet()
                .maybeIncrementHighWatermark(new LogOffsetMetadata(replica.getLocalLogEndOffset()));
        replica.makeFollower(role(replica, 1));
        replica.makeLeader(role(replica, 2));
        KvTablet tablet = replica.getKvTablet();
        RocksDBKv rocks = tablet.getRocksDBKv();
        byte[] first = progressKey(10L, 1);
        byte[] second = progressKey(20L, 1);
        assertThatThrownBy(() -> tablet.lookupPhysicalKey(first))
                .isInstanceOf(LeaderNotAvailableException.class);
        rocks.getDb().compactRange();
        assertProgressRow(KvValueLayout.TAGGED, first, rocks.get(first), row(10L, 1, 100L));
        assertProgressRow(KvValueLayout.TAGGED, second, rocks.get(second), row(20L, 1, 200L));
        TableMetadata update =
                new TableMetadata(
                        main,
                        Collections.emptyList(),
                        false,
                        PartitionTombstone.EMPTY.withDeletedPartition(10L));
        serverMetadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        null,
                        Collections.emptySet(),
                        Collections.singletonList(update),
                        Collections.emptyList()));
        assertThat(tablet.lookupPhysicalKey(first).isPresent()).isFalse();
        assertThat(rocks.get(first)).isNotNull();
        assertProgressRow(
                KvValueLayout.TAGGED,
                second,
                tablet.lookupPhysicalKey(second).value(),
                row(20L, 1, 200L));
        rocks.getDb().compactRange();
        assertThat(rocks.get(first)).isNull();
        assertProgressRow(KvValueLayout.TAGGED, second, rocks.get(second), row(20L, 1, 200L));
    }

    @Test
    void testTaggedIndexProgressWalReplay() {
        SystemKvCodec codec = new SystemKvCodec(KvValueLayout.TAGGED);
        List<SystemKvCodec.EncodedSystemRecord> records =
                codec.encodeSystemRecords(
                        Arrays.asList(
                                KvSystemRecord.upsert(KvNamespace.INDEX_PROGRESS, row(23L, 1, 91L)),
                                KvSystemRecord.delete(
                                        KvNamespace.INDEX_PROGRESS, row(23L, 1, null))));
        for (SystemKvCodec.EncodedSystemRecord record : records) {
            SystemKvCodec.EncodedSystemRecord replayed =
                    codec.tryDecodeSystemWalRow(
                            SystemKvCodec.toSystemWalRow(2, record), record.changeType, 0);
            assertThat(replayed.key).isEqualTo(record.key);
            if (record.changeType == ChangeType.DELETE) {
                assertThat(replayed.kvValue()).isNull();
            } else {
                byte[] value = replayed.kvValue();
                assertThat(value).isEqualTo(record.kvValue());
                assertThat(KvValueLayout.TAGGED.readSchemaId(MemorySegment.wrap(value))).isZero();
                assertThat(KvValueLayout.TAGGED.readValueTag(value)).isEqualTo(23L);
                assertProgressRow(KvValueLayout.TAGGED, replayed.key, value, row(23L, 1, 91L));
                assertThat(value.length - KvValueLayout.TAGGED.valueTagLength())
                        .isLessThan(record.walPayload.length);
            }
        }
        assertThatThrownBy(
                        () ->
                                codec.encodeSystemRecords(
                                        Collections.singletonList(
                                                progress(ChangeType.UPDATE_AFTER, 1, 91L))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static KvRecordBatch data(Replica replica, int schemaId, Object[]... rows)
            throws Exception {
        Schema schema = replica.getSchemaGetter().getSchema(schemaId);
        return serializedBatch(
                replica,
                schemaId,
                builder -> {
                    CompactedKeyEncoder keys =
                            new CompactedKeyEncoder(
                                    schema.getRowType(), schema.getPrimaryKeyIndexes());
                    for (Object[] fields : rows) {
                        BinaryRow data = DataTestUtils.compactedRow(schema.getRowType(), fields);
                        builder.append(keys.encodeKey(data), data);
                    }
                });
    }

    private static KvRecordBatch serializedBatch(
            Replica replica, int schemaId, ThrowingConsumer<KvRecordBatchBuilder, Exception> append)
            throws Exception {
        try (KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        schemaId,
                        Integer.MAX_VALUE,
                        new UnmanagedPagedOutputView(100),
                        replica.getTableInfo().getTableConfig().getKvFormat())) {
            append.accept(builder);
            return DefaultKvRecordBatch.pointToBytesView(builder.build());
        }
    }

    private static void assertProgress(Replica replica, int sourceBucket, long expectedOffset)
            throws IOException {
        KvTablet tablet = replica.getKvTablet();
        byte[] key = progressKey(sourceBucket);
        assertProgressRow(
                tablet.getKvValueLayout(),
                key,
                tablet.lookupPhysicalKey(key).value(),
                row(NO_PARTITION_ID, sourceBucket, expectedOffset));
    }

    private static void assertRocksDbProgress(
            Replica replica, int sourceBucket, long expectedOffset) throws IOException {
        KvTablet tablet = replica.getKvTablet();
        byte[] key = progressKey(sourceBucket);
        assertProgressRow(
                tablet.getKvValueLayout(),
                key,
                tablet.getRocksDBKv().get(key),
                row(NO_PARTITION_ID, sourceBucket, expectedOffset));
    }

    private static void assertProgressRow(
            KvValueLayout layout, byte[] physicalKey, byte[] value, InternalRow expected) {
        BinaryValue decoded =
                KeyExcludedValueCodec.create(
                                new FixedSchemaGetter(
                                        INDEX_PROGRESS_SCHEMA_ID, INDEX_PROGRESS_SCHEMA),
                                layout,
                                INDEX_PROGRESS_SCHEMA.getPrimaryKeyColumnNames(),
                                KvKeyLayout.NAMESPACED)
                        .newDecoder()
                        .decode(KvNamespace.INDEX_PROGRESS, physicalKey, value);
        assertThat(decoded.schemaId).isEqualTo(INDEX_PROGRESS_SCHEMA_ID);
        assertThatRow(decoded.row)
                .withSchema(INDEX_PROGRESS_SCHEMA.getRowType())
                .isEqualTo(expected);
    }

    private static void assertLookupValue(
            Replica replica, int schemaId, byte[] key, InternalRow expected) throws IOException {
        assertDataValue(
                replica, schemaId, replica.getKvTablet().lookupPhysicalKey(key).value(), expected);
    }

    private static void assertDataValue(
            Replica replica, int schemaId, byte[] value, InternalRow expectedRow) {
        SchemaGetter schemas = replica.getSchemaGetter();
        BinaryValue actual =
                new ValueDecoder(
                                schemas,
                                replica.getTableInfo().getTableConfig().getKvFormat(),
                                replica.getKvTablet().getKvValueLayout())
                        .decodeValue(value);
        assertThat(actual.schemaId).isEqualTo((short) schemaId);
        assertThatRow(actual.row)
                .withSchema(schemas.getSchema(schemaId).getRowType())
                .isEqualTo(expectedRow);
    }

    private static Iterator<LogRecordBatch> namespacedWal(Replica replica) throws IOException {
        return replica.getLogTablet()
                .read(0, Integer.MAX_VALUE, FetchIsolation.LOG_END, false)
                .getRecords()
                .batches()
                .iterator();
    }

    @ParameterizedTest
    @EnumSource(
            value = LogFormat.class,
            names = {"ARROW", "COMPACTED"})
    void testNamespacedWalRecoveryAcrossDataSchemas(LogFormat format) throws Exception {
        logFormat = format;
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT().copy(false))
                        .column("b", DataTypes.STRING().copy(false))
                        .primaryKey("b", "a")
                        .build();
        Replica replica = makeNamespacedReplica(schema, null);
        holdableKvFlushScheduler.holdFlushes();
        put(
                replica,
                data(replica, 1, new Object[] {1, "old"}),
                progress(ChangeType.UPDATE_AFTER, 1, 10L));
        Schema newer =
                Schema.newBuilder().fromSchema(schema).column("added", DataTypes.BIGINT()).build();
        zkClient.registerSchema(DATA1_TABLE_PATH_PK, newer, 2);
        serverMetadataCache.updateLatestSchema(DATA1_TABLE_ID_PK, new SchemaInfo(newer, 2));
        put(
                replica,
                data(replica, 2, new Object[] {2, "new", 99L}),
                progress(ChangeType.UPDATE_AFTER, 1, 20L));
        // Update an existing composite key before inserting a distinct ordinary-write key.
        put(replica, data(replica, 2, new Object[] {2, "new", 100L}));
        replica.getKvTablet()
                .putAsLeader(data(replica, 2, new Object[] {2, "ordinary", 100L}), null);
        replica.getLogTablet()
                .maybeIncrementHighWatermark(new LogOffsetMetadata(replica.getLocalLogEndOffset()));
        long committedEnd = replica.getLocalLogEndOffset();
        put(replica, data(replica, 1, new Object[] {3, "old-schema"}));
        List<LogRecordBatch> batches = new ArrayList<>();
        namespacedWal(replica).forEachRemaining(batches::add);
        assertThat(batches)
                .extracting(LogRecordBatch::schemaId)
                .containsExactly((short) 1, (short) 2, (short) 2, (short) 2, (short) 2);
        assertThat(batches)
                .extracting(LogRecordBatch::getRecordCount)
                .containsExactly(2, 2, 2, 1, 1);
        replica.makeFollower(role(replica, 1));
        replica.truncateTo(committedEnd);
        replica.makeLeader(role(replica, 2));
        KvTablet tablet = replica.getKvTablet();
        CompactedKeyEncoder keys =
                new CompactedKeyEncoder(
                        RowType.of(DataTypes.STRING().copy(false), DataTypes.INT().copy(false)),
                        new int[] {0, 1});
        assertLookupValue(
                replica,
                2,
                KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, keys.encodeKey(row("old", 1))),
                row(1, "old", null));
        assertLookupValue(
                replica,
                2,
                KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, keys.encodeKey(row("new", 2))),
                row(2, "new", 100L));
        assertLookupValue(
                replica,
                2,
                KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, keys.encodeKey(row("ordinary", 2))),
                row(2, "ordinary", 100L));
        byte[] truncatedKey =
                KvKeyLayout.NAMESPACED.encode(
                        KvNamespace.DATA, keys.encodeKey(row("old-schema", 3)));
        assertThat(tablet.lookupPhysicalKey(truncatedKey).value()).isNull();
        assertProgress(replica, 1, 20L);
        assertThat(tablet.getMaterializedRowCount()).isEqualTo(3);
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(committedEnd);
    }

    @ParameterizedTest
    @EnumSource(
            value = LogFormat.class,
            names = {"ARROW", "COMPACTED"})
    void testNamespacedSnapshotAndOrderedSourceRecovery(LogFormat format, @TempDir File snapshotDir)
            throws Exception {
        logFormat = format;
        ManuallyTriggeredScheduledExecutorService snapshotScheduler =
                new ManuallyTriggeredScheduledExecutorService();
        TestingCompletedKvSnapshotCommitter snapshotStore =
                new TestingCompletedKvSnapshotCommitter();
        TestSnapshotContext context =
                new TestSnapshotContext(snapshotDir.getPath(), snapshotStore, snapshotScheduler);
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, context);
        LogTablet log = replica.getLogTablet();
        put(
                replica,
                data(
                        replica,
                        1,
                        new Object[] {1, "old"},
                        new Object[] {2, "initial"},
                        new Object[] {4, "untouched"}),
                progress(ChangeType.UPDATE_AFTER, 2, 10L));
        log.maybeIncrementHighWatermark(new LogOffsetMetadata(log.localLogEndOffset()));
        flushAndWait(replica.getKvTablet(), log.localLogEndOffset());
        snapshotScheduler.triggerAllNonPeriodicTasks();
        CompletedSnapshot snapshot =
                snapshotStore.waitUntilSnapshotComplete(replica.getTableBucket(), 0);
        assertThat(replica.getKvTablet().getMaterializedRowCount()).isEqualTo(3);
        holdableKvFlushScheduler.holdFlushes();
        KvRecordBatch source =
                serializedBatch(
                        replica,
                        1,
                        builder -> {
                            builder.append(new byte[] {1}, null);
                            for (String value : Arrays.asList("first", "second")) {
                                builder.append(
                                        new byte[] {2},
                                        DataTestUtils.compactedRow(
                                                DATA1_SCHEMA_PK.getRowType(),
                                                new Object[] {2, value}));
                            }
                        });
        source.ensureValid();
        put(replica, source, progress(ChangeType.UPDATE_AFTER, 1, 20L));
        KvTablet tablet = replica.getKvTablet();
        assertThat(tablet.lookupPhysicalKey(new byte[] {0, 1}).isDeleted()).isTrue();
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 1})).isNotNull();
        log.maybeIncrementHighWatermark(new LogOffsetMetadata(log.localLogEndOffset()));
        flushNamespaced(replica);
        byte[] committedData = tablet.getRocksDBKv().get(new byte[] {0, 2});
        assertDataValue(replica, 1, committedData, row(2, "second"));
        assertThat(tablet.getRocksDBKv().get(progressKey(1))).isNotNull();
        assertThat(tablet.getMaterializedRowCount()).isEqualTo(2);
        long remoteEnd = log.localLogEndOffset();
        remoteLogManager.registerReplica(replica);
        remoteLogManager.startLogTiering(replica);
        log.roll(Optional.empty());
        remoteLogTaskScheduler.triggerPeriodicScheduledTasks();
        TableBucket bucket = replica.getTableBucket();
        assertThat(remoteLogManager.remoteLogTablet(bucket).getRemoteLogEndOffset())
                .hasValue(remoteEnd);
        int remoteReads = remoteLogStorage.fetchLogDataInvocationCount();
        put(
                replica,
                serializedBatch(
                        replica,
                        1,
                        builder -> {
                            builder.append(new byte[] {4}, null);
                            builder.append(
                                    new byte[] {3},
                                    DataTestUtils.compactedRow(
                                            DATA1_SCHEMA_PK.getRowType(),
                                            new Object[] {3, "pending"}));
                        }),
                progress(ChangeType.UPDATE_AFTER, 1, 30L),
                progress(ChangeType.DELETE, 2, null));
        FileLogRecords tail =
                (FileLogRecords)
                        log.read(remoteEnd, Integer.MAX_VALUE, FetchIsolation.LOG_END, true)
                                .getRecords();
        ByteBuffer ownedTail = ByteBuffer.allocate(tail.sizeInBytes());
        tail.readInto(ownedTail, 0);
        MemoryLogRecords savedTail = MemoryLogRecords.pointToByteBuffer(ownedTail);
        replica.makeFollower(role(replica, 1));
        // Match follower bootstrap from the uploaded manifest, retaining independently owned tail
        // bytes.
        replica.truncateFullyAndStartAt(remoteEnd);
        replica.appendRecordsToFollower(savedTail);
        assertThat(snapshot.getLogOffset()).isLessThan(log.localLogStartOffset());
        assertThat(log.localLogStartOffset()).isEqualTo(remoteEnd);
        assertThat(log.getHighWatermark()).isEqualTo(remoteEnd);
        replica.makeLeader(role(replica, 2));
        assertThat(remoteLogStorage.fetchLogDataInvocationCount()).isGreaterThan(remoteReads);
        tablet = replica.getKvTablet();
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 2})).isEqualTo(committedData);
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 1})).isNull();
        assertDataValue(
                replica, 1, tablet.getRocksDBKv().get(new byte[] {0, 4}), row(4, "untouched"));
        assertRocksDbProgress(replica, 1, 20L);
        assertRocksDbProgress(replica, 2, 10L);
        assertThat(tablet.lookupPhysicalKey(new byte[] {0, 4}).isDeleted()).isTrue();
        assertThat(tablet.lookupPhysicalKey(progressKey(2)).isDeleted()).isTrue();
        byte[] pendingData = tablet.lookupPhysicalKey(new byte[] {0, 3}).value();
        assertDataValue(replica, 1, pendingData, row(3, "pending"));
        byte[] pendingProgress = tablet.lookupPhysicalKey(progressKey(1)).value();
        assertProgressRow(
                tablet.getKvValueLayout(),
                progressKey(1),
                pendingProgress,
                row(NO_PARTITION_ID, 1, 30L));
        assertThat(tablet.getFlushedLogOffset()).isLessThan(log.localLogEndOffset());
        assertThat(tablet.getMaterializedRowCount()).isEqualTo(2);
        flushNamespaced(replica);
        assertThat(tablet.getMaterializedRowCount()).isEqualTo(2);
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 3})).isEqualTo(pendingData);
        assertThat(tablet.getRocksDBKv().get(progressKey(1))).isEqualTo(pendingProgress);
        assertThat(tablet.getRocksDBKv().get(progressKey(2))).isNull();
    }

    @ParameterizedTest
    @CsvSource({
        "0,INSERT_CHANGE",
        "1,UNKNOWN_SCHEMA",
        "0,BAD_CHANGE",
        "0,DATA_NAMESPACE",
        "0,NULL_PAYLOAD",
        "0,TRUNCATED_PAYLOAD",
        "0,DATA_WITH_PAYLOAD"
    })
    void testNamespacedSystemSchemaRecovery(int systemSchemaId, String corruption)
            throws Exception {
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        SystemKvCodec codec = new SystemKvCodec(KvValueLayout.PLAIN);
        List<KvSystemRecord> records =
                Collections.singletonList(progress(ChangeType.UPDATE_AFTER, 1, 10L));
        byte[] payload = codec.encodeSystemRecords(records).get(0).walPayload;
        MemorySegment.wrap(payload).putShort(0, (short) systemSchemaId);
        ChangeType type = ChangeType.UPDATE_AFTER;
        KvNamespace namespace = KvNamespace.INDEX_PROGRESS;
        String expectedError = "Unknown INDEX_PROGRESS schema id: 1";
        if (corruption.equals("INSERT_CHANGE")) {
            type = ChangeType.INSERT;
            expectedError = "Invalid system change type: INSERT";
        } else if (corruption.equals("BAD_CHANGE")) {
            type = ChangeType.APPEND_ONLY;
            expectedError = "Invalid system change type: APPEND_ONLY";
        } else if (corruption.equals("DATA_NAMESPACE")) {
            namespace = KvNamespace.DATA;
            expectedError = "DATA uses the batch schema";
        } else if (corruption.equals("NULL_PAYLOAD") || corruption.equals("TRUNCATED_PAYLOAD")) {
            payload = corruption.equals("NULL_PAYLOAD") ? null : new byte[] {1};
            expectedError = "Invalid system payload";
        }
        RowType walType = SystemKvCodec.walSchema(DATA1_SCHEMA_PK).getRowType();
        GenericRow row = new GenericRow(walType.getFieldCount());
        row.setField(walType.getFieldCount() - 2, namespace.id());
        row.setField(walType.getFieldCount() - 1, payload);
        if (corruption.equals("DATA_WITH_PAYLOAD")) {
            row.setField(walType.getFieldCount() - 2, null);
            expectedError = "DATA record must not carry system payload";
        }
        CompactedWalBuilder wal =
                new CompactedWalBuilder(1, walType, new TestingMemorySegmentPool(1024));
        try {
            wal.append(type, row);
            replica.getLogTablet().appendAsLeader(wal.build());
        } finally {
            wal.deallocate();
        }
        replica.getLogTablet()
                .maybeIncrementHighWatermark(new LogOffsetMetadata(replica.getLocalLogEndOffset()));
        replica.makeFollower(role(replica, 1));
        assertThatThrownBy(() -> replica.makeLeader(role(replica, 2)))
                .hasRootCauseMessage(expectedError);
        assertThat(replica.isLeader()).isFalse();
    }

    private void flushNamespaced(Replica replica) throws Exception {
        KvTablet tablet = replica.getKvTablet();
        long end = replica.getLocalLogEndOffset();
        tablet.requestFlush(end, NOPErrorHandler.INSTANCE);
        holdableKvFlushScheduler.runHeldFlushes();
        assertThat(tablet.getFlushedLogOffset()).isEqualTo(end);
    }

    private static LogAppendInfo put(
            Replica replica, KvRecordBatch source, KvSystemRecord... systemRecords)
            throws Exception {
        return replica.getKvTablet()
                .putAsLeader(source, null, MergeMode.DEFAULT, Arrays.asList(systemRecords));
    }

    @ParameterizedTest
    @EnumSource(
            value = LogFormat.class,
            names = {"ARROW", "COMPACTED"})
    void testEmptyDataPreservesWriterSequence(LogFormat format) throws Exception {
        logFormat = format;
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        holdableKvFlushScheduler.holdFlushes();
        KvRecordTestUtils.KvRecordBatchFactory factory =
                KvRecordTestUtils.KvRecordBatchFactory.of(1);
        put(replica, data(replica, 1), progress(ChangeType.UPDATE_AFTER, 1, 10L));
        KvRecordBatch source = factory.ofRecords(Collections.emptyList(), 100L, 0);
        put(replica, source);
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(2);
        assertThat(put(replica, source, progress(ChangeType.UPDATE_AFTER, 1, 20L)).duplicated())
                .isTrue();
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(2);
        assertProgress(replica, 1, 10L);
        put(
                replica,
                factory.ofRecords(Collections.emptyList(), 100L, 1),
                progress(ChangeType.UPDATE_AFTER, 1, 30L));
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(3);
        flushNamespaced(replica);
        KvTablet tablet = replica.getKvTablet();
        assertRocksDbProgress(replica, 1, 30L);
        assertThat(tablet.getMaterializedRowCount()).isZero();
        assertThat(tablet.limitScan(10)).isEmpty();
        assertThat(tablet.openScan("namespaced-empty-data", -1L, 0L).getContext()).isNull();
        KvRecordTestUtils.KvRecordFactory rows =
                KvRecordTestUtils.KvRecordFactory.of(DATA1_SCHEMA_PK.getRowType());
        long beforeDelete = replica.getLocalLogEndOffset();
        put(
                replica,
                factory.ofRecords(rows.ofRecord(new byte[] {99}, null)),
                progress(ChangeType.UPDATE_AFTER, 1, 40L));
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(beforeDelete + 1);
        flushNamespaced(replica);
        assertRocksDbProgress(replica, 1, 40L);
        assertThat(tablet.getMaterializedRowCount()).isZero();
        KvRecordBatch mixed =
                factory.ofRecords(
                        Collections.singletonList(
                                rows.ofRecord(new byte[] {1}, new Object[] {1, "mixed"})),
                        100L,
                        2);
        long beforeMixed = replica.getLocalLogEndOffset();
        LogAppendInfo first = put(replica, mixed, progress(ChangeType.UPDATE_AFTER, 1, 50L));
        assertThat(first.lastOffset()).isEqualTo(beforeMixed + 1);
        LogAppendInfo retry = put(replica, mixed, progress(ChangeType.UPDATE_AFTER, 1, 60L));
        assertThat(retry.duplicated()).isTrue();
        assertThat(retry.lastOffset()).isEqualTo(first.lastOffset());
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(first.lastOffset() + 1);
        assertProgress(replica, 1, 50L);
    }

    @Test
    void testNamespacedRejectsIndexedFormat() throws Exception {
        registerNamespacedTable(DATA1_SCHEMA_PK, KvFormat.INDEXED);
        Replica replica =
                makeReplica(
                        DATA1_PHYSICAL_TABLE_PATH_PK,
                        new TableBucket(DATA1_TABLE_ID_PK, 1),
                        true,
                        null,
                        TabletManagerBase.getTableInfo(zkClient, DATA1_TABLE_PATH_PK));
        assertThatThrownBy(() -> replica.makeLeader(role(replica, INITIAL_LEADER_EPOCH)))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Namespaced KV requires COMPACTED format");
    }

    @Test
    void testInvalidSystemRowsAreRejectedBeforeAnyWrite() throws Exception {
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        KvTablet tablet = replica.getKvTablet();
        KvRecordBatch data = data(replica, 1, new Object[] {1, "data"});
        List<List<KvSystemRecord>> invalid =
                Arrays.asList(
                        null,
                        Collections.singletonList(null),
                        Collections.singletonList(
                                KvSystemRecord.upsert(KvNamespace.INDEX_PROGRESS, row(1))),
                        Collections.singletonList(
                                KvSystemRecord.upsert(
                                        KvNamespace.INDEX_PROGRESS, GenericRow.of(null, 1, 1L))),
                        Collections.singletonList(
                                KvSystemRecord.upsert(
                                        KvNamespace.INDEX_PROGRESS, row(NO_PARTITION_ID, 1, null))),
                        Collections.singletonList(
                                KvSystemRecord.upsert(KvNamespace.INDEX_PROGRESS, row(0L, 1, 1L))));
        for (List<KvSystemRecord> records : invalid) {
            assertThatThrownBy(() -> tablet.putAsLeader(data, null, MergeMode.DEFAULT, records))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(replica.getLocalLogEndOffset()).isZero();
            assertThat(tablet.lookupPhysicalKey(new byte[] {0, 1}).isPresent()).isFalse();
        }
    }

    @Test
    void testNamespacedAdmissionRejectsOversizedBatch() throws Exception {
        conf.set(ConfigOptions.KV_WRITE_BUFFER_SIZE, MemorySize.parse("1kb"));
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        holdableKvFlushScheduler.holdFlushes();
        KvTablet kvTablet = replica.getKvTablet();
        KvRecordBatch smallSource = data(replica, 1, new Object[] {1, "data"});
        List<KvSystemRecord> progress =
                Collections.nCopies(6000, progress(ChangeType.UPDATE_AFTER, 1, Long.MAX_VALUE));
        assertThatThrownBy(
                        () -> kvTablet.putAsLeader(smallSource, null, MergeMode.DEFAULT, progress))
                .isInstanceOf(StorageBackpressureException.class);
        assertThat(replica.getLocalLogEndOffset()).isZero();
        assertThat(kvTablet.lookupPhysicalKey(new byte[] {0, 1}).isPresent()).isFalse();
        put(replica, data(replica, 1), progress(ChangeType.DELETE, 1, null));
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(1);
        assertThat(kvTablet.lookupPhysicalKey(progressKey(1)).isDeleted()).isTrue();
    }

    @Test
    void testNamespacedAppendFailureRollsBackState() throws Exception {
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        holdableKvFlushScheduler.holdFlushes();
        KvTablet tablet = replica.getKvTablet();
        KvRecordTestUtils.KvRecordBatchFactory factory =
                KvRecordTestUtils.KvRecordBatchFactory.of(1);
        put(replica, factory.ofRecords(Collections.emptyList(), 100L, 0));
        KvRecordTestUtils.KvRecordFactory rows =
                KvRecordTestUtils.KvRecordFactory.of(DATA1_SCHEMA_PK.getRowType());
        List<KvRecord> data =
                Collections.singletonList(rows.ofRecord(new byte[] {1}, new Object[] {1, "data"}));
        KvSystemRecord progress = progress(ChangeType.UPDATE_AFTER, 1, 10L);
        long before = replica.getLocalLogEndOffset();
        assertThatThrownBy(() -> put(replica, factory.ofRecords(data, 100L, 2), progress))
                .isInstanceOf(OutOfOrderSequenceException.class);
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(before);
        assertThat(tablet.lookupPhysicalKey(new byte[] {0, 1}).isPresent()).isFalse();
        assertThat(tablet.lookupPhysicalKey(progressKey(1)).isPresent()).isFalse();
        assertThat(tablet.getMaterializedRowCount()).isZero();
        put(replica, factory.ofRecords(data, 100L, 1), progress);
        flushNamespaced(replica);
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 1})).isNotNull();
        assertThat(tablet.getRocksDBKv().get(progressKey(1))).isNotNull();
        assertThat(tablet.getMaterializedRowCount()).isEqualTo(1);
    }

    @Test
    void testNamespacedWalAllocationFailureRollsBackState() throws Exception {
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        holdableKvFlushScheduler.holdFlushes();
        LazyMemorySegmentPool pool = kvManager.getMemorySegmentPool();
        int usedPages = pool.usedPages();
        List<MemorySegment> held =
                pool.allocatePages((int) (pool.totalSize() / pool.pageSize()) - 1);
        KvRecordBatch source = data(replica, 1, new Object[] {1, "data"});
        List<KvSystemRecord> progress =
                Collections.nCopies(pool.pageSize() / 4, progress(ChangeType.UPDATE_AFTER, 1, 10L));
        try {
            // DATA and the initial trailer bytes fit the remaining page. Completing the trailer
            // needs a page held by another writer and fails at the production allocation timeout.
            assertThatThrownBy(
                            () ->
                                    replica.getKvTablet()
                                            .putAsLeader(source, null, MergeMode.DEFAULT, progress))
                    .isInstanceOf(EOFException.class);
        } finally {
            pool.returnAll(held);
        }
        assertThat(pool.usedPages()).isEqualTo(usedPages);
        KvTablet tablet = replica.getKvTablet();
        assertThat(replica.getLocalLogEndOffset()).isZero();
        assertThat(tablet.lookupPhysicalKey(new byte[] {0, 1}).isPresent()).isFalse();
        assertThat(tablet.lookupPhysicalKey(progressKey(1)).isPresent()).isFalse();
        put(replica, source, progress.get(0));
        flushNamespaced(replica);
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 1})).isNotNull();
        assertThat(tablet.getRocksDBKv().get(progressKey(1))).isNotNull();
        assertThat(tablet.getMaterializedRowCount()).isEqualTo(1);
    }

    @Test
    void testManagerDataQueriesAndWriteViews() throws Exception {
        conf.set(ConfigOptions.KV_USE_PREFIX_BLOOM_FILTER, true);
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.TINYINT().copy(false))
                        .column("b", DataTypes.TINYINT().copy(false))
                        .primaryKey("a", "b")
                        .build();
        registerNamespacedTable(schema, KvFormat.COMPACTED, "a");
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID_PK, 1);
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, 2);
        List<Integer> isr = Collections.singletonList(TABLET_SERVER_ID);
        makeKvTableAsLeader(
                bucket, DATA1_TABLE_PATH_PK, replicas, isr, INITIAL_LEADER_EPOCH, false);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        assertThat(replica.getTableInfo().getBucketKeys()).containsExactly("a");
        KvTablet tablet = replica.getKvTablet();
        holdableKvFlushScheduler.holdFlushes();
        List<byte[]> keys = Arrays.asList(new byte[] {0, 0, 2}, new byte[] {0, 1, 2});
        assertThat(replica.lookupsFromBufferOrKv(keys)).containsOnlyNulls();
        CompletableFuture<Map<TableBucket, LookupResultForBucket>> future =
                new CompletableFuture<>();
        replicaManager.lookups(
                true,
                20000,
                1,
                Collections.singletonMap(bucket, keys),
                (short) 1,
                future::complete);
        LookupResultForBucket result = future.get(5, TimeUnit.SECONDS).get(bucket);
        assertThat(result.failed()).isFalse();
        assertThat(result.lookupValues()).hasSize(2).doesNotContainNull();
        KvSystemRecord system = progress(ChangeType.UPDATE_AFTER, 1, 20L);
        put(replica, data(replica, 1), system);
        assertThat(replica.lookupsFromBufferOrKv(keys)).doesNotContainNull();
        assertThat(replica.lookups(keys)).containsOnlyNulls();
        assertThat(tablet.lookupPhysicalKey(new byte[] {0, 0, 0, 2}).isPresent()).isFalse();
        flushNamespaced(replica);
        assertThat(replica.lookups(keys)).doesNotContainNull();
        remoteLogManager.registerReplica(replica);
        remoteLogManager.startLogTiering(replica);
        replica.getLogTablet().roll(Optional.empty());
        remoteLogTaskScheduler.triggerPeriodicScheduledTasks();
        assertThat(replica.getLogTablet().canFetchFromRemoteLog(0)).isTrue();
        FetchReqInfo request = new FetchReqInfo(bucket.getTableId(), 0, Integer.MAX_VALUE);
        for (FetchLogReadPreference preference : FetchLogReadPreference.values()) {
            for (int replicaId : new int[] {-1, 2}) {
                FetchParams params =
                        new FetchParamsBuilder(replicaId, Integer.MAX_VALUE)
                                .withReadPreference(preference)
                                .build();
                Errors error =
                        replicaManager
                                .readFromLog(
                                        params, Collections.singletonMap(bucket, request), null)
                                .get(bucket)
                                .getFetchLogResultForBucket()
                                .getError()
                                .error();
                assertThat(error).isEqualTo(replicaId < 0 ? Errors.INVALID_REQUEST : Errors.NONE);
            }
        }
        assertThat(tablet.getRocksDBKv().get(progressKey(2))).isNull();
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 1, 2})).isNotNull();
        assertThat(replica.prefixLookup(new byte[] {0, 0})).hasSize(1);
        assertThat(replica.prefixLookup(new byte[] {0})).hasSize(2);
        assertThatThrownBy(() -> replica.prefixLookup(new byte[] {0}, 1))
                .isInstanceOf(LookupLimitExceededException.class);
        assertThat(replica.limitKvScan(1).getRecordCount()).isEqualTo(1);
        try (RocksDBKv.ReadView view = tablet.getRocksDBKv().openReadView()) {
            assertThat(readPrefix(view, new byte[] {1}, 0)).hasSize(1);
        }
        assertThat(tablet.getRocksDBKv().get(progressKey(1))).isNotNull();
        for (byte[] invalid : new byte[][] {new byte[0], new byte[] {1}, new byte[] {2}}) {
            assertThatThrownBy(() -> replica.lookups(Collections.singletonList(invalid)))
                    .isInstanceOf(InvalidRequestException.class);
            assertThatThrownBy(() -> replica.prefixLookup(invalid))
                    .isInstanceOf(InvalidRequestException.class);
        }
        put(
                replica,
                serializedBatch(replica, 1, builder -> builder.append(new byte[] {0, 2}, null)));
        assertThat(replica.lookupsFromBufferOrKv(Collections.singletonList(new byte[] {0, 0, 2})))
                .containsOnlyNulls();
        assertThat(replica.lookups(Collections.singletonList(new byte[] {0, 0, 2})))
                .doesNotContainNull();
        flushNamespaced(replica);
        assertThat(replica.lookups(Collections.singletonList(new byte[] {0, 0, 2})))
                .containsOnlyNulls();
        assertThat(replica.lookups(Collections.singletonList(keys.get(1)))).doesNotContainNull();
        assertThat(tablet.getMaterializedRowCount()).isEqualTo(1);
        assertThat(tablet.limitScan(10)).hasSize(1);
        try (ScannerContext scan = tablet.openScan("namespaced-data", -1L, 0L).getContext()) {
            assertThat(scan).isNotNull();
            assertThat(scan.isValid()).isTrue();
            scan.advance();
            assertThat(scan.isValid()).isFalse();
        }
        put(replica, data(replica, 1), progress(ChangeType.DELETE, 1, null));
        assertThat(tablet.lookupPhysicalKey(progressKey(1)).isDeleted()).isTrue();
        flushNamespaced(replica);
        assertThat(tablet.getMaterializedRowCount()).isEqualTo(1);
        List<byte[]> values = new ArrayList<>();
        try (RocksDBKv.ReadView view = tablet.getRocksDBKv().openReadView()) {
            view.forEachPrefixUpTo(new byte[0], 10, null, (key, value) -> values.add(value));
        }
        assertThat(values).hasSize(1);
    }
}
