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
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.InvalidTargetColumnException;
import org.apache.fluss.exception.OutOfOrderSequenceException;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.metadata.AggFunctions;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.FileLogProjection;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordTestUtils;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.LogTestBase;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.ProjectionPushdownCache;
import org.apache.fluss.record.TestData;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.record.bytesview.MultiBytesView;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.kv.autoinc.AutoIncrementManager;
import org.apache.fluss.server.kv.autoinc.TestingSequenceGeneratorFactory;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.Key;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.KvEntry;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.PreparedFlush;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.Value;
import org.apache.fluss.server.kv.rocksdb.RocksDBKv;
import org.apache.fluss.server.kv.rocksdb.RocksDBKvTestUtils;
import org.apache.fluss.server.kv.rocksdb.RocksDBStatistics;
import org.apache.fluss.server.kv.rowmerger.RowMerger;
import org.apache.fluss.server.kv.scan.OpenScanResult;
import org.apache.fluss.server.kv.scan.ScannerContext;
import org.apache.fluss.server.kv.snapshot.TabletState;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.LogTestUtils;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.StringType;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.ManualClock;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import io.github.fluss_contrib.rocksdb.FlushOptions;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.Statistics;
import io.github.fluss_contrib.rocksdb.TickerType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.File;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA2_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA2_SCHEMA;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.NO_SUPERSEDED_VERSION;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.createBasicMemoryLogRecords;
import static org.apache.fluss.testutils.LogRecordsAssert.assertThatLogRecords;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Fail.fail;

/** Test for {@link KvTablet}. */
class KvTabletTest {

    private static final short schemaId = 1;
    private final Configuration conf = new Configuration();
    private final RowType baseRowType = TestData.DATA1_ROW_TYPE;
    private final KvRecordTestUtils.KvRecordBatchFactory kvRecordBatchFactory =
            KvRecordTestUtils.KvRecordBatchFactory.of(schemaId);
    private final KvRecordTestUtils.KvRecordFactory kvRecordFactory =
            KvRecordTestUtils.KvRecordFactory.of(baseRowType);

    private @TempDir File tempLogDir;
    private @TempDir File tmpKvDir;

    private TestingSchemaGetter schemaGetter;
    private LogTablet logTablet;
    private KvTablet kvTablet;
    private ExecutorService executor;

    @BeforeEach
    void beforeEach() {
        executor = Executors.newFixedThreadPool(3);
    }

    @AfterEach
    void afterEach() throws Exception {
        IOUtils.closeAll(
                () -> {
                    if (kvTablet != null) {
                        kvTablet.close();
                    }
                },
                () -> {
                    if (logTablet != null) {
                        logTablet.close();
                    }
                },
                executor::shutdown);
    }

    private void initLogTabletAndKvTablet(Schema schema, Map<String, String> tableConfig)
            throws Exception {
        initLogTabletAndKvTablet(
                TablePath.of("testDb", "t1"), schema, tableConfig, SystemClock.getInstance());
    }

    private void initLogTabletAndKvTablet(
            Schema schema, Map<String, String> tableConfig, Clock clock) throws Exception {
        initLogTabletAndKvTablet(TablePath.of("testDb", "t1"), schema, tableConfig, clock);
    }

    private void initLogTabletAndKvTablet(
            TablePath tablePath, Schema schema, Map<String, String> tableConfig) throws Exception {
        initLogTabletAndKvTablet(tablePath, schema, tableConfig, SystemClock.getInstance());
    }

    private void initLogTabletAndKvTablet(
            TablePath tablePath, Schema schema, Map<String, String> tableConfig, Clock clock)
            throws Exception {
        PhysicalTablePath physicalTablePath = PhysicalTablePath.of(tablePath);
        schemaGetter = new TestingSchemaGetter(new SchemaInfo(schema, schemaId));
        logTablet = createLogTablet(tempLogDir, 0L, physicalTablePath, clock);
        TableBucket tableBucket = logTablet.getTableBucket();
        kvTablet =
                createKvTablet(
                        physicalTablePath,
                        tableBucket,
                        logTablet,
                        tmpKvDir,
                        schemaGetter,
                        tableConfig,
                        clock);
    }

    private LogTablet createLogTablet(File tempLogDir, long tableId, PhysicalTablePath tablePath)
            throws Exception {
        return createLogTablet(tempLogDir, tableId, tablePath, SystemClock.getInstance());
    }

    private LogTablet createLogTablet(
            File tempLogDir, long tableId, PhysicalTablePath tablePath, Clock clock)
            throws Exception {
        File logTabletDir =
                LogTestUtils.makeRandomLogTabletDir(
                        tempLogDir, tablePath.getDatabaseName(), tableId, tablePath.getTableName());
        return LogTablet.create(
                tempLogDir,
                tablePath,
                logTabletDir,
                conf,
                new AtomicBoolean(
                        conf.get(ConfigOptions.LOG_RETENTION_ROLL_ACTIVE_SEGMENT_ENABLED)),
                TestingMetricGroups.TABLET_SERVER_METRICS,
                0,
                new FlussScheduler(1),
                LogFormat.ARROW,
                1,
                true,
                clock,
                true);
    }

    private KvTablet createKvTablet(
            PhysicalTablePath tablePath,
            TableBucket tableBucket,
            LogTablet logTablet,
            File tmpKvDir,
            SchemaGetter schemaGetter,
            Map<String, String> tableConfig)
            throws Exception {
        return createKvTablet(
                tablePath,
                tableBucket,
                logTablet,
                tmpKvDir,
                schemaGetter,
                tableConfig,
                null,
                SystemClock.getInstance());
    }

    private KvTablet createKvTablet(
            PhysicalTablePath tablePath,
            TableBucket tableBucket,
            LogTablet logTablet,
            File tmpKvDir,
            SchemaGetter schemaGetter,
            Map<String, String> tableConfig,
            Clock clock)
            throws Exception {
        return createKvTablet(
                tablePath,
                tableBucket,
                logTablet,
                tmpKvDir,
                schemaGetter,
                tableConfig,
                null,
                clock);
    }

    private KvTablet createKvTablet(
            PhysicalTablePath tablePath,
            TableBucket tableBucket,
            LogTablet logTablet,
            File tmpKvDir,
            SchemaGetter schemaGetter,
            Map<String, String> tableConfig,
            KvFlushScheduler kvFlushScheduler)
            throws Exception {
        return createKvTablet(
                tablePath,
                tableBucket,
                logTablet,
                tmpKvDir,
                schemaGetter,
                tableConfig,
                kvFlushScheduler,
                SystemClock.getInstance());
    }

    private KvTablet createKvTablet(
            PhysicalTablePath tablePath,
            TableBucket tableBucket,
            LogTablet logTablet,
            File tmpKvDir,
            SchemaGetter schemaGetter,
            Map<String, String> tableConfig,
            @Nullable KvFlushScheduler kvFlushScheduler,
            Clock clock)
            throws Exception {
        TableConfig tableConf = new TableConfig(Configuration.fromMap(tableConfig));
        RowMerger rowMerger = RowMerger.create(tableConf, KvFormat.COMPACTED, schemaGetter);
        AutoIncrementManager autoIncrementManager =
                new AutoIncrementManager(
                        schemaGetter,
                        tablePath.getTablePath(),
                        new TableConfig(new Configuration()),
                        new TestingSequenceGeneratorFactory());

        if (kvFlushScheduler == null) {
            return KvTablet.create(
                    tablePath,
                    tableBucket,
                    logTablet,
                    tmpKvDir,
                    conf,
                    TestingMetricGroups.TABLET_SERVER_METRICS,
                    new RootAllocator(Long.MAX_VALUE),
                    new TestingMemorySegmentPool(10 * 1024),
                    KvFormat.COMPACTED,
                    rowMerger,
                    DEFAULT_COMPRESSION,
                    schemaGetter,
                    tableConf.getChangelogImage(),
                    KvManager.getDefaultRateLimiter(),
                    autoIncrementManager,
                    clock,
                    tableConf);
        }
        return KvTablet.create(
                tablePath,
                tableBucket,
                logTablet,
                tmpKvDir,
                conf,
                TestingMetricGroups.TABLET_SERVER_METRICS,
                new RootAllocator(Long.MAX_VALUE),
                new TestingMemorySegmentPool(10 * 1024),
                KvFormat.COMPACTED,
                rowMerger,
                DEFAULT_COMPRESSION,
                schemaGetter,
                tableConf.getChangelogImage(),
                KvManager.getDefaultRateLimiter(),
                null,
                kvFlushScheduler,
                null,
                autoIncrementManager,
                clock,
                tableConf);
    }

    @Test
    void testRowTtlProcessTimeValueTimestampUsesClock() throws Exception {
        long writeTimestampMs = 123456789L;
        long walTimestampFloorMs = writeTimestampMs + 1000L;
        ManualClock clock = new ManualClock(walTimestampFloorMs);
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, kvTtlProcessTimeConfig(), clock);
        logTablet.appendAsLeader(
                logRecords(
                        0L,
                        Collections.singletonList(ChangeType.INSERT),
                        Collections.singletonList(new Object[] {0, "seed"})));
        clock.advanceTime(Duration.ofMillis(writeTimestampMs - walTimestampFloorMs));

        KvRecord record = kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, "a"});
        LogAppendInfo appendInfo =
                kvTablet.putAsLeader(
                        kvRecordBatchFactory.ofRecords(Collections.singletonList(record)), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        byte[] value = readRawValue("k1");
        BinaryValue decoded = decodeTaggedValue(value);

        assertThat(readTaggedValueTag(value)).isEqualTo(writeTimestampMs);
        assertThat(appendInfo.maxTimestamp()).isEqualTo(walTimestampFloorMs);
        assertThat(decoded.row.getInt(0)).isEqualTo(1);
        assertThat(decoded.row.getString(1).toString()).isEqualTo("a");
    }

    @Test
    void testReadApisReturnValueBodySlices() throws Exception {
        initLogTabletAndKvTablet(
                DATA1_SCHEMA_PK, kvTtlProcessTimeConfig(), new ManualClock(123456789L));

        byte[] key = "slice-key".getBytes();
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(key, new Object[] {1, "value"})),
                null);

        ByteArraySlice bufferedValue =
                kvTablet.multiGetFromBufferOrKv(Collections.singletonList(key)).get(0);

        flushAndWait(kvTablet, Long.MAX_VALUE);
        ByteArraySlice lookupValue = kvTablet.multiGet(Collections.singletonList(key)).get(0);
        ByteArraySlice prefixLookupValue = kvTablet.prefixLookup(key).get(0);
        ByteArraySlice limitScanValue = kvTablet.limitScan(1).get(0);
        byte[] expectedValue =
                ValueEncoder.encodeValue(
                        schemaId, compactedRow(baseRowType, new Object[] {1, "value"}));

        assertValueBodySlice(bufferedValue, expectedValue);
        assertValueBodySlice(lookupValue, expectedValue);
        assertValueBodySlice(prefixLookupValue, expectedValue);
        assertValueBodySlice(limitScanValue, expectedValue);
    }

    @Test
    void testRowTtlEventTimeValueTimestampUsesTimeColumn() throws Exception {
        Schema eventTimeSchema = eventTimeSchema();
        Map<String, String> tableConfig = kvTtlEventTimeConfig();
        initLogTabletAndKvTablet(eventTimeSchema, tableConfig, new ManualClock(123456789L));

        KvRecordTestUtils.KvRecordFactory eventTimeRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(eventTimeSchema.getRowType());
        KvRecord record =
                eventTimeRecordFactory.ofRecord(
                        "k1".getBytes(), new Object[] {1, 1234L, "event-time-row"});
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(Collections.singletonList(record)), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        byte[] value = readRawValue("k1");
        BinaryValue decoded = decodeTaggedValue(value);

        assertThat(readTaggedValueTag(value)).isEqualTo(1234L);
        assertThat(decoded.row.getInt(0)).isEqualTo(1);
        assertThat(decoded.row.getLong(1)).isEqualTo(1234L);
        assertThat(decoded.row.getString(2).toString()).isEqualTo("event-time-row");
    }

    @Test
    void testRowTtlNullEventTimeValueNeverExpires() throws Exception {
        Schema eventTimeSchema = eventTimeSchema();
        Map<String, String> tableConfig = kvTtlEventTimeConfig();
        ManualClock clock = new ManualClock(123456789L);
        initLogTabletAndKvTablet(eventTimeSchema, tableConfig, clock);

        KvRecordTestUtils.KvRecordFactory eventTimeRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(eventTimeSchema.getRowType());
        KvRecord record =
                eventTimeRecordFactory.ofRecord(
                        "k1".getBytes(), new Object[] {1, null, "null-event-time-row"});
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(Collections.singletonList(record)), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        byte[] value = readRawValue("k1");
        BinaryValue decoded = decodeTaggedValue(value);

        assertThat(readTaggedValueTag(value))
                .isEqualTo(RowTtlTimestampProvider.NEVER_EXPIRE_TIMESTAMP_MS);
        assertThat(decoded.row.getInt(0)).isEqualTo(1);
        assertThat(decoded.row.isNullAt(1)).isTrue();
        assertThat(decoded.row.getString(2).toString()).isEqualTo("null-event-time-row");

        clock.advanceTime(Duration.ofHours(2L));
        kvTablet.getRocksDBKv().getDb().compactRange();

        assertThat(kvTablet.multiGet(Collections.singletonList("k1".getBytes())).get(0))
                .isNotNull();
    }

    @Test
    void testPartialUpdateFromNullEventTimeExpiresWholeRowAfterCompaction() throws Exception {
        long eventTimestampMs = 1000L;
        ManualClock clock = new ManualClock(eventTimestampMs);
        Schema eventTimeSchema = eventTimeSchema();
        initLogTabletAndKvTablet(eventTimeSchema, kvTtlEventTimeConfig(), clock);

        String key = "partial-event-time";
        KvRecordTestUtils.KvRecordFactory eventTimeRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(eventTimeSchema.getRowType());
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        eventTimeRecordFactory.ofRecord(
                                key.getBytes(), new Object[] {1, null, "retained-name"})),
                null);
        // Persist the never-expiring version before overwriting it with a partial update.
        flushAndWait(kvTablet, Long.MAX_VALUE);

        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        eventTimeRecordFactory.ofRecord(
                                key.getBytes(),
                                new Object[] {1, eventTimestampMs, "ignored-name"})),
                new int[] {0, 1});
        flushAndWait(kvTablet, Long.MAX_VALUE);

        byte[] value = readRawValue(key);
        BinaryValue updatedValue = decodeTaggedValue(value);
        assertThat(readTaggedValueTag(value)).isEqualTo(eventTimestampMs);
        assertThat(updatedValue.row.getLong(1)).isEqualTo(eventTimestampMs);
        assertThat(updatedValue.row.getString(2).toString()).isEqualTo("retained-name");

        clock.advanceTime(Duration.ofHours(2L));
        kvTablet.getRocksDBKv().getDb().compactRange();

        assertThat(kvTablet.multiGet(Collections.singletonList(key.getBytes())).get(0)).isNull();
    }

    @Test
    void testPartialUpdateWithoutEventTimeRetainsTimestampForCompaction() throws Exception {
        long eventTimestampMs = 1000L;
        ManualClock clock = new ManualClock(eventTimestampMs);
        Schema eventTimeSchema = eventTimeSchema();
        initLogTabletAndKvTablet(eventTimeSchema, kvTtlEventTimeConfig(), clock);

        String key = "retained-event-time";
        KvRecordTestUtils.KvRecordFactory eventTimeRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(eventTimeSchema.getRowType());
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        eventTimeRecordFactory.ofRecord(
                                key.getBytes(), new Object[] {1, eventTimestampMs, "old-name"})),
                null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        eventTimeRecordFactory.ofRecord(
                                key.getBytes(), new Object[] {1, null, "new-name"})),
                new int[] {0, 2});
        flushAndWait(kvTablet, Long.MAX_VALUE);

        byte[] value = readRawValue(key);
        BinaryValue updatedValue = decodeTaggedValue(value);
        assertThat(readTaggedValueTag(value)).isEqualTo(eventTimestampMs);
        assertThat(updatedValue.row.getLong(1)).isEqualTo(eventTimestampMs);
        assertThat(updatedValue.row.getString(2).toString()).isEqualTo("new-name");

        clock.advanceTime(Duration.ofHours(2L));
        kvTablet.getRocksDBKv().getDb().compactRange();

        assertThat(kvTablet.multiGet(Collections.singletonList(key.getBytes())).get(0)).isNull();
    }

    @Test
    void testKvTTLCompactionRemovesExpiredRowsFromLookupAndScan() throws Exception {
        long writeTimestampMs = 1000L;
        ManualClock clock = new ManualClock(writeTimestampMs);
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, kvTtlProcessTimeConfig(), clock);

        String expiredKey = "mm-expired-target";
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                expiredKey.getBytes(), new Object[] {0, "expired-target"})),
                null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        clock.advanceTime(Duration.ofHours(2L));
        List<KvRecord> freshRows = new ArrayList<>();
        // These keys precede the expired key and cross the filter's 1000-entry clock refresh.
        int freshPrefixRows = 1001;
        for (int i = 0; i < freshPrefixRows; i++) {
            String key = String.format("aa-fresh-%04d", i);
            freshRows.add(
                    kvRecordFactory.ofRecord(
                            key.getBytes(), new Object[] {i + 1, "fresh-prefix-" + i}));
        }
        String freshKey = "zz-fresh";
        freshRows.add(kvRecordFactory.ofRecord(freshKey.getBytes(), new Object[] {2000, "fresh"}));
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(freshRows), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        kvTablet.getRocksDBKv().getDb().compactRange();

        List<ByteArraySlice> lookupValues =
                kvTablet.multiGet(Arrays.asList(expiredKey.getBytes(), freshKey.getBytes()));
        assertThat(lookupValues.get(0)).isNull();
        assertThat(lookupValues.get(1)).isNotNull();

        ValueDecoder valueDecoder =
                new ValueDecoder(schemaGetter, KvFormat.COMPACTED, KvValueLayout.TAGGED);
        OpenScanResult result = kvTablet.openScan("scanner-row-ttl", -1L, 0L);
        ScannerContext context = result.getContext();
        assertThat(context).isNotNull();
        List<String> scannedNames = new ArrayList<>();
        while (context.isValid()) {
            BinaryValue value = valueDecoder.decodeValue(context.currentValue());
            scannedNames.add(value.row.getString(1).toString());
            context.advance();
        }
        context.checkIteratorStatus();
        context.close();

        assertThat(scannedNames)
                .hasSize(freshPrefixRows + 1)
                .doesNotContain("expired-target")
                .contains("fresh");
    }

    @Test
    void testDropDeletesDirectoryWhenAvoidFlushOptionFails() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());
        RocksDBKv failingRocksDBKv =
                RocksDBKvTestUtils.spyWithAvoidFlushFailure(
                        kvTablet.getRocksDBKv(), new RocksDBException("expected"));
        Field rocksDBKvField = KvTablet.class.getDeclaredField("rocksDBKv");
        rocksDBKvField.setAccessible(true);
        rocksDBKvField.set(kvTablet, failingRocksDBKv);

        assertThatCode(kvTablet::drop).doesNotThrowAnyException();
        assertThat(kvTablet.getKvTabletDir()).doesNotExist();
    }

    @Test
    void testInvalidPartialUpdate1() throws Exception {
        final Schema schema1 = DATA2_SCHEMA;
        initLogTabletAndKvTablet(schema1, new HashMap<>());
        KvRecordTestUtils.KvRecordFactory data2kvRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(schema1.getRowType());
        KvRecordBatch kvRecordBatch =
                kvRecordBatchFactory.ofRecords(
                        Collections.singletonList(
                                data2kvRecordFactory.ofRecord(
                                        "k1".getBytes(), new Object[] {1, null, null})));
        // target columns don't contain primary key columns
        assertThatThrownBy(() -> kvTablet.putAsLeader(kvRecordBatch, new int[] {1, 2}))
                .isInstanceOf(InvalidTargetColumnException.class)
                .hasMessage(
                        "The target write columns [b, c] must contain the primary key columns [a].");
    }

    @Test
    void testInvalidPartialUpdate2() throws Exception {
        // the column not in target columns is not null
        final Schema schema2 =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .column("c", new StringType(false))
                        .primaryKey("a")
                        .build();
        initLogTabletAndKvTablet(schema2, new HashMap<>());
        KvRecordTestUtils.KvRecordFactory data2kvRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(schema2.getRowType());
        KvRecordBatch kvRecordBatch =
                kvRecordBatchFactory.ofRecords(
                        Collections.singletonList(
                                data2kvRecordFactory.ofRecord(
                                        "k1".getBytes(), new Object[] {1, null, "str"})));
        assertThatThrownBy(() -> kvTablet.putAsLeader(kvRecordBatch, new int[] {0, 1}))
                .isInstanceOf(InvalidTargetColumnException.class)
                .hasMessage(
                        "Partial Update requires all columns except primary key to be nullable, but column c is NOT NULL.");
        assertThatThrownBy(() -> kvTablet.putAsLeader(kvRecordBatch, new int[] {0, 2}))
                .isInstanceOf(InvalidTargetColumnException.class)
                .hasMessage(
                        "Partial Update requires all columns except primary key to be nullable, but column c is NOT NULL.");
    }

    @Test
    void testPartialUpdateAndDelete() throws Exception {
        initLogTabletAndKvTablet(DATA2_SCHEMA, new HashMap<>());
        RowType rowType = DATA2_SCHEMA.getRowType();
        KvRecordTestUtils.KvRecordFactory data2kvRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(rowType);

        // create one kv batch with only writing first one column
        KvRecordBatch kvRecordBatch =
                kvRecordBatchFactory.ofRecords(
                        data2kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, null, null}),
                        data2kvRecordFactory.ofRecord(
                                "k2".getBytes(), new Object[] {2, null, null}),
                        data2kvRecordFactory.ofRecord(
                                "k2".getBytes(), new Object[] {2, null, null}));

        int[] targetColumns = new int[] {0};

        kvTablet.putAsLeader(kvRecordBatch, targetColumns);
        long endOffset = logTablet.localLogEndOffset();

        // expected cdc log records for putting order: batch1, batch2;
        List<MemoryLogRecords> expectedLogs =
                Collections.singletonList(
                        logRecords(
                                rowType,
                                0,
                                Arrays.asList(
                                        // -- for batch 1
                                        ChangeType.INSERT, ChangeType.INSERT),
                                Arrays.asList(
                                        // for k1
                                        new Object[] {1, null, null},
                                        // for k2: +I, the second K2 update is skipped
                                        new Object[] {2, null, null})));

        LogRecords actualLogRecords = readLogRecords();

        checkEqual(actualLogRecords, expectedLogs, rowType);

        flushAndWait(kvTablet, Long.MAX_VALUE);

        // create one kv batch with only writing second one column
        KvRecordBatch kvRecordBatch2 =
                kvRecordBatchFactory.ofRecords(
                        data2kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, "v11", null}),
                        data2kvRecordFactory.ofRecord(
                                "k2".getBytes(), new Object[] {2, "v21", null}),
                        data2kvRecordFactory.ofRecord(
                                "k2".getBytes(), new Object[] {2, "v23", null}));

        targetColumns = new int[] {0, 1};
        kvTablet.putAsLeader(kvRecordBatch2, targetColumns);

        expectedLogs =
                Collections.singletonList(
                        logRecords(
                                rowType,
                                endOffset,
                                Arrays.asList(
                                        // -- for k1
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER,
                                        // -- for k2
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER,
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER),
                                Arrays.asList(
                                        // for k1
                                        new Object[] {1, null, null},
                                        new Object[] {1, "v11", null},
                                        // for k2: -U, +U
                                        new Object[] {2, null, null},
                                        new Object[] {2, "v21", null},
                                        // for k2: -U, +U
                                        new Object[] {2, "v21", null},
                                        new Object[] {2, "v23", null})));
        actualLogRecords = readLogRecords(endOffset);
        checkEqual(actualLogRecords, expectedLogs, rowType);
        endOffset = logTablet.localLogEndOffset();

        // now, not use partial update, update all columns, it should still work
        KvRecordBatch kvRecordBatch3 =
                kvRecordBatchFactory.ofRecords(
                        Arrays.asList(
                                data2kvRecordFactory.ofRecord(
                                        "k1".getBytes(), new Object[] {1, null, "c3"}),
                                data2kvRecordFactory.ofRecord(
                                        "k3".getBytes(), new Object[] {3, null, "v211"})));

        targetColumns = new int[] {0, 2};
        kvTablet.putAsLeader(kvRecordBatch3, targetColumns);

        expectedLogs =
                Collections.singletonList(
                        logRecords(
                                rowType,
                                endOffset,
                                Arrays.asList(
                                        // -- for k1
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER,
                                        // -- for k3
                                        ChangeType.INSERT),
                                Arrays.asList(
                                        // for k1
                                        new Object[] {1, "v11", null},
                                        new Object[] {1, "v11", "c3"},
                                        // for k3: +I
                                        new Object[] {3, null, "v211"})));
        actualLogRecords = readLogRecords(endOffset);

        checkEqual(actualLogRecords, expectedLogs, rowType);

        endOffset = logTablet.localLogEndOffset();

        // now, partial delete "k1", delete column 1
        targetColumns = new int[] {0, 1};
        kvRecordBatch =
                kvRecordBatchFactory.ofRecords(
                        Collections.singletonList(
                                data2kvRecordFactory.ofRecord("k1".getBytes(), null)));
        kvTablet.putAsLeader(kvRecordBatch, targetColumns);

        // check cdc log, should produce -U, +U
        actualLogRecords = readLogRecords(endOffset);
        expectedLogs =
                Collections.singletonList(
                        logRecords(
                                rowType,
                                endOffset,
                                Arrays.asList(
                                        // -- for k1
                                        ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                                Arrays.asList(
                                        new Object[] {1, "v11", "c3"},
                                        new Object[] {1, null, "c3"})));
        checkEqual(actualLogRecords, expectedLogs, rowType);
        // we can still get "k1" from pre-write buffer
        assertThat(kvTablet.getKvPreWriteBuffer().get(Key.of("k1".getBytes())))
                .isEqualTo(valueOf(compactedRow(rowType, new Object[] {1, null, "c3"})));

        endOffset = logTablet.localLogEndOffset();
        // now, partial delete "k1", delete column 2, should produce -D
        targetColumns = new int[] {0, 2};
        kvRecordBatch =
                kvRecordBatchFactory.ofRecords(
                        Collections.singletonList(
                                data2kvRecordFactory.ofRecord("k1".getBytes(), null)));

        kvTablet.putAsLeader(kvRecordBatch, targetColumns);
        // check cdc log, should produce -D
        actualLogRecords = readLogRecords(endOffset);
        expectedLogs =
                Collections.singletonList(
                        logRecords(
                                rowType,
                                endOffset,
                                Collections.singletonList(
                                        // -- for k1
                                        ChangeType.DELETE),
                                Collections.singletonList(new Object[] {1, null, "c3"})));
        checkEqual(actualLogRecords, expectedLogs, rowType);
        // now we can not get "k1" from pre-write buffer
        assertThat(kvTablet.getKvPreWriteBuffer().get(Key.of("k1".getBytes()))).isNotNull();

        // Test schema evolution.
        schemaGetter.updateLatestSchemaInfo(new SchemaInfo(DATA1_SCHEMA, 2));
        rowType = DATA1_SCHEMA.getRowType();

        kvRecordBatch =
                kvRecordBatchFactory.ofRecords(
                        data2kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, null, "c3"}),
                        data2kvRecordFactory.ofRecord("k2".getBytes(), null),
                        data2kvRecordFactory.ofRecord(
                                "k3".getBytes(), new Object[] {3, "31", "c4"}));
        endOffset = logTablet.localLogEndOffset();
        kvTablet.putAsLeader(kvRecordBatch, new int[] {0, 1, 2});
        // check cdc log, should produce +I and -D.
        actualLogRecords = readLogRecords(endOffset);
        expectedLogs =
                Collections.singletonList(
                        logRecords(
                                rowType,
                                endOffset,
                                Arrays.asList(
                                        ChangeType.INSERT,
                                        ChangeType.DELETE,
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER),
                                Arrays.asList(
                                        new Object[] {1, null},
                                        new Object[] {2, "v23"},
                                        new Object[] {3, null},
                                        new Object[] {3, "31"}),
                                (short) 2));
        checkEqual(actualLogRecords, expectedLogs, rowType);
    }

    @Test
    void testPartialUpdateFirstInsertThenUpdate() throws Exception {
        initLogTabletAndKvTablet(DATA2_SCHEMA, new HashMap<>());
        RowType rowType = DATA2_SCHEMA.getRowType();
        KvRecordTestUtils.KvRecordFactory data2kvRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(rowType);

        // First insert: partial update columns a and b, column c should be null
        KvRecordBatch batch1 =
                kvRecordBatchFactory.ofRecords(
                        data2kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, "v1", "ignored"}));
        kvTablet.putAsLeader(batch1, new int[] {0, 1});
        long endOffset = logTablet.localLogEndOffset();

        // Verify first insert stored correctly with null for non-target column
        assertThat(kvTablet.getKvPreWriteBuffer().get(Key.of("k1".getBytes())))
                .isEqualTo(valueOf(compactedRow(rowType, new Object[] {1, "v1", null})));

        // Second update: partial update columns a and c, column b should retain "v1"
        KvRecordBatch batch2 =
                kvRecordBatchFactory.ofRecords(
                        data2kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, "ignored2", "c1"}));
        kvTablet.putAsLeader(batch2, new int[] {0, 2});

        // Verify: b should retain "v1" from first insert, c should be updated to "c1"
        assertThat(kvTablet.getKvPreWriteBuffer().get(Key.of("k1".getBytes())))
                .isEqualTo(valueOf(compactedRow(rowType, new Object[] {1, "v1", "c1"})));

        // Verify CDC log for the second update
        LogRecords actualLogRecords = readLogRecords(endOffset);
        List<MemoryLogRecords> expectedLogs =
                Collections.singletonList(
                        logRecords(
                                rowType,
                                endOffset,
                                Arrays.asList(ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                                Arrays.asList(
                                        new Object[] {1, "v1", null},
                                        new Object[] {1, "v1", "c1"})));
        checkEqual(actualLogRecords, expectedLogs, rowType);
    }

    @Test
    void testBatchOldValuesPreserveOrderedChangelogAndBufferedTombstones() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1", new Object[] {1, "v1"}),
                        kvRecordFactory.ofRecord("k2", new Object[] {2, "v2"})),
                null);
        flushAndWait(kvTablet, Long.MAX_VALUE);
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k2", null),
                        kvRecordFactory.ofRecord("k3", new Object[] {3, "v3"})),
                null);
        long offset = logTablet.localLogEndOffset();
        Statistics statistics = kvTablet.getRocksDBKv().getStatistics();
        long gets = statistics.getTickerCount(TickerType.NUMBER_KEYS_READ);
        long calls = statistics.getTickerCount(TickerType.NUMBER_MULTIGET_CALLS);
        long keys = statistics.getTickerCount(TickerType.NUMBER_MULTIGET_KEYS_READ);
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1", new Object[] {1, "v11"}),
                        kvRecordFactory.ofRecord("k1", null),
                        kvRecordFactory.ofRecord("k1", new Object[] {1, "v12"}),
                        kvRecordFactory.ofRecord("missing", null),
                        kvRecordFactory.ofRecord("missing", null),
                        kvRecordFactory.ofRecord("k2", new Object[] {2, "v22"}),
                        kvRecordFactory.ofRecord("k3", new Object[] {3, "v33"}),
                        kvRecordFactory.ofRecord("k3", null)),
                null);
        assertThat(statistics.getTickerCount(TickerType.NUMBER_MULTIGET_CALLS) - calls)
                .isEqualTo(1);
        assertThat(statistics.getTickerCount(TickerType.NUMBER_MULTIGET_KEYS_READ) - keys)
                .isEqualTo(2);
        assertThat(statistics.getTickerCount(TickerType.NUMBER_KEYS_READ) - gets).isZero();
        checkEqual(
                readLogRecords(offset),
                Collections.singletonList(
                        logRecords(
                                offset,
                                Arrays.asList(
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER,
                                        ChangeType.DELETE,
                                        ChangeType.INSERT,
                                        ChangeType.INSERT,
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER,
                                        ChangeType.DELETE),
                                Arrays.asList(
                                        new Object[] {1, "v1"},
                                        new Object[] {1, "v11"},
                                        new Object[] {1, "v11"},
                                        new Object[] {1, "v12"},
                                        new Object[] {2, "v22"},
                                        new Object[] {3, "v3"},
                                        new Object[] {3, "v33"},
                                        new Object[] {3, "v33"}))));
    }

    @ParameterizedTest
    @CsvSource({"7, 1, 0", "8, 0, 1"})
    void testWalBatchLookupAfterStreamingUpserts(
            int batchSize, int expectedGets, int expectedMultiGetCalls) throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("table.changelog.image", "WAL");
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, config);
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("new0", new Object[] {0, "old"}),
                        kvRecordFactory.ofRecord("k2", new Object[] {2, "v2"})),
                null);
        flushAndWait(kvTablet, Long.MAX_VALUE);
        List<KvRecord> records = new ArrayList<>();
        List<Object[]> expectedRows = new ArrayList<>();
        for (int i = 0; i < batchSize - 2; i++) {
            records.add(kvRecordFactory.ofRecord("new" + i, new Object[] {i, "new"}));
            expectedRows.add(new Object[] {i, "new"});
        }
        records.add(kvRecordFactory.ofRecord("new0", null));
        records.add(kvRecordFactory.ofRecord("k2", null));
        expectedRows.add(new Object[] {0, "new"});
        expectedRows.add(new Object[] {2, "v2"});
        List<ChangeType> expectedChanges =
                new ArrayList<>(Collections.nCopies(batchSize - 2, ChangeType.UPDATE_AFTER));
        expectedChanges.add(ChangeType.DELETE);
        expectedChanges.add(ChangeType.DELETE);
        long offset = logTablet.localLogEndOffset();
        Statistics statistics = kvTablet.getRocksDBKv().getStatistics();
        long gets = statistics.getTickerCount(TickerType.NUMBER_KEYS_READ);
        long calls = statistics.getTickerCount(TickerType.NUMBER_MULTIGET_CALLS);
        long keys = statistics.getTickerCount(TickerType.NUMBER_MULTIGET_KEYS_READ);
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(records), null);
        assertThat(statistics.getTickerCount(TickerType.NUMBER_KEYS_READ) - gets)
                .isEqualTo(expectedGets);
        assertThat(statistics.getTickerCount(TickerType.NUMBER_MULTIGET_CALLS) - calls)
                .isEqualTo(expectedMultiGetCalls);
        assertThat(statistics.getTickerCount(TickerType.NUMBER_MULTIGET_KEYS_READ) - keys)
                .isEqualTo(expectedMultiGetCalls);
        checkEqual(
                readLogRecords(offset),
                Collections.singletonList(logRecords(offset, expectedChanges, expectedRows)));
    }

    @Test
    void testPutWithMultiThread() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());
        // create two kv batches
        KvRecordBatch kvRecordBatch1 =
                kvRecordBatchFactory.ofRecords(
                        Arrays.asList(
                                kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, "v11"}),
                                kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v21"}),
                                kvRecordFactory.ofRecord(
                                        "k2".getBytes(), new Object[] {2, "v23"})));

        KvRecordBatch kvRecordBatch2 =
                kvRecordBatchFactory.ofRecords(
                        Arrays.asList(
                                kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v22"}),
                                kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, "v21"}),
                                kvRecordFactory.ofRecord("k1".getBytes(), null)));

        // expected cdc log records for putting order: batch1, batch2;
        List<MemoryLogRecords> expectedLogs1 =
                Arrays.asList(
                        logRecords(
                                0L,
                                Arrays.asList(
                                        // -- for batch 1
                                        ChangeType.INSERT,
                                        ChangeType.INSERT,
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER),
                                Arrays.asList(
                                        // --- cdc log for batch 1
                                        // for k1
                                        new Object[] {1, "v11"},
                                        // for k2: +I
                                        new Object[] {2, "v21"},
                                        // for k2: -U, +U
                                        new Object[] {2, "v21"},
                                        new Object[] {2, "v23"})),
                        logRecords(
                                4L,
                                Arrays.asList(
                                        // -- for batch2
                                        // for k2
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER,
                                        // for k1
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER,
                                        ChangeType.DELETE),
                                Arrays.asList(
                                        // -- cdc log for batch 2
                                        // for k2: -U, +U
                                        new Object[] {2, "v23"},
                                        new Object[] {2, "v22"},
                                        // for k1:  -U, +U
                                        new Object[] {1, "v11"},
                                        new Object[] {1, "v21"},
                                        // for k1: -D
                                        new Object[] {1, "v21"})));
        // expected log last offset for each putting with putting order: batch1, batch2
        List<Long> expectLogLastOffset1 = Arrays.asList(3L, 8L);

        // expected cdc log records for putting order: batch2, batch1;
        List<MemoryLogRecords> expectedLogs2 =
                Arrays.asList(
                        logRecords(
                                0L,
                                Arrays.asList(
                                        ChangeType.INSERT, ChangeType.INSERT, ChangeType.DELETE),
                                Arrays.asList(
                                        // --- cdc log for batch 2
                                        // for k2
                                        new Object[] {2, "v22"},
                                        // for k1
                                        new Object[] {1, "v21"},
                                        new Object[] {1, "v21"})),
                        logRecords(
                                3L,
                                Arrays.asList(
                                        ChangeType.INSERT,
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER,
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER),
                                Arrays.asList(
                                        // -- cdc log for batch 1
                                        // for k1
                                        new Object[] {1, "v11"},
                                        // for k2, -U, +U
                                        new Object[] {2, "v22"},
                                        new Object[] {2, "v21"},
                                        // for k2, -U, +U
                                        new Object[] {2, "v21"},
                                        new Object[] {2, "v23"})));
        // expected log last offset for each putting with putting order: batch2, batch1
        List<Long> expectLogLastOffset2 = Arrays.asList(2L, 7L);

        // start two thread to put records, one to put batch1, one to put batch2;
        // each thread will sleep for a random time;
        // so, the putting order can be batch1, batch2; or batch2, batch1
        Random random = new Random();
        List<Future<LogAppendInfo>> putFutures = new ArrayList<>();
        putFutures.add(
                executor.submit(
                        () -> {
                            Thread.sleep(random.nextInt(100));
                            return kvTablet.putAsLeader(kvRecordBatch1, null);
                        }));
        putFutures.add(
                executor.submit(
                        () -> {
                            Thread.sleep(random.nextInt(100));
                            return kvTablet.putAsLeader(kvRecordBatch2, null);
                        }));

        List<Long> actualLogEndOffset = new ArrayList<>();
        for (Future<LogAppendInfo> future : putFutures) {
            actualLogEndOffset.add(future.get().lastOffset());
        }
        Collections.sort(actualLogEndOffset);

        LogRecords actualLogRecords = readLogRecords();
        // with putting order: batch1, batch2
        if (actualLogEndOffset.equals(expectLogLastOffset1)) {
            checkEqual(actualLogRecords, expectedLogs1);
        } else if (actualLogEndOffset.equals(expectLogLastOffset2)) {
            // with putting order: batch2, batch1
            checkEqual(actualLogRecords, expectedLogs2);
        } else {
            fail(
                    "The putting order is not batch1, batch2; or batch2, batch1. The actual log end offset is: "
                            + actualLogEndOffset
                            + ". The expected log end offset is: "
                            + expectLogLastOffset1
                            + " or "
                            + expectLogLastOffset2);
        }
    }

    @Test
    void testAutoIncrementWithMultiThread() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("user_name", DataTypes.STRING())
                        .column("uid", DataTypes.INT())
                        .primaryKey("user_name")
                        .enableAutoIncrement("uid")
                        .build();
        initLogTabletAndKvTablet(schema, new HashMap<>());
        KvRecordTestUtils.KvRecordFactory recordFactory =
                KvRecordTestUtils.KvRecordFactory.of(
                        schema.getRowType().project(Collections.singletonList("user_name")));

        // start threads to put records
        List<Future<LogAppendInfo>> putFutures = new ArrayList<>();
        for (int i = 1; i <= 30; ) {
            String k1 = "k" + i++;
            String k2 = "k" + i++;
            String k3 = "k" + i++;
            KvRecordBatch kvRecordBatch1 =
                    kvRecordBatchFactory.ofRecords(
                            Arrays.asList(
                                    recordFactory.ofRecord(k1.getBytes(), new Object[] {k1}),
                                    recordFactory.ofRecord(k2.getBytes(), new Object[] {k2}),
                                    recordFactory.ofRecord(k3.getBytes(), new Object[] {k3})));
            // test concurrent putting to test thread-safety of AutoIncrementManager
            putFutures.add(
                    executor.submit(() -> kvTablet.putAsLeader(kvRecordBatch1, new int[] {0})));
        }

        // wait for all putting finished
        for (Future<LogAppendInfo> future : putFutures) {
            future.get();
        }

        LogRecords actualLogRecords = readLogRecords(logTablet, 0L, null);
        LogRecordReadContext context =
                LogRecordReadContext.createArrowReadContext(
                        schema.getRowType(), schemaId, schemaGetter);
        List<Integer> actualUids = new ArrayList<>();
        for (LogRecordBatch actualNext : actualLogRecords.batches()) {
            CloseableIterator<LogRecord> iterator = actualNext.records(context);
            while (iterator.hasNext()) {
                LogRecord record = iterator.next();
                assertThat(record.getChangeType()).isEqualTo(ChangeType.INSERT);
                assertThat(record.getRow().isNullAt(1)).isFalse();
                actualUids.add(record.getRow().getInt(1));
            }
        }
        // create a List from 1 to 30
        List<Integer> expectedUids =
                IntStream.rangeClosed(1, 30).boxed().collect(Collectors.toList());
        assertThat(actualUids).isEqualTo(expectedUids);
    }

    @Test
    void testAutoIncrementWithInvalidTargetColumns() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("user_name", DataTypes.STRING())
                        .column("uid", DataTypes.INT())
                        .column("age", DataTypes.INT())
                        .primaryKey("user_name")
                        .enableAutoIncrement("uid")
                        .build();
        initLogTabletAndKvTablet(schema, new HashMap<>());
        KvRecordTestUtils.KvRecordFactory recordFactory =
                KvRecordTestUtils.KvRecordFactory.of(schema.getRowType());

        KvRecordBatch kvRecordBatch =
                kvRecordBatchFactory.ofRecords(
                        Arrays.asList(
                                recordFactory.ofRecord(
                                        "k1".getBytes(), new Object[] {"k1", null, null}),
                                recordFactory.ofRecord(
                                        "k2".getBytes(), new Object[] {"k2", null, null})));
        // target columns contain auto-increment column
        assertThatThrownBy(() -> kvTablet.putAsLeader(kvRecordBatch, new int[] {0, 1}))
                .isInstanceOf(InvalidTargetColumnException.class)
                .hasMessageContaining(
                        "Auto-increment column [uid] at index 1 must not be included in target columns.");

        // no specify target columns, which is also invalid for auto-increment
        assertThatThrownBy(() -> kvTablet.putAsLeader(kvRecordBatch, null))
                .isInstanceOf(InvalidTargetColumnException.class)
                .hasMessageContaining(
                        "The table contains an auto-increment column [uid], but update target columns are not explicitly specified.");

        // valid case: target columns don't contain auto-increment column
        kvTablet.putAsLeader(kvRecordBatch, new int[] {0, 2});
    }

    @Test
    void testPutAsLeaderWithOutOfOrderSequenceException() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());
        long writeId = 100L;
        List<KvRecord> kvData1 =
                Arrays.asList(
                        kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, "v11"}),
                        kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v21"}),
                        kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v23"}));
        KvRecordBatch kvRecordBatch1 = kvRecordBatchFactory.ofRecords(kvData1, writeId, 0);

        List<KvRecord> kvData2 =
                Arrays.asList(
                        kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v22"}),
                        kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, "v21"}),
                        kvRecordFactory.ofRecord("k1".getBytes(), null));
        KvRecordBatch kvRecordBatch2 = kvRecordBatchFactory.ofRecords(kvData2, writeId, 3);
        kvTablet.putAsLeader(kvRecordBatch1, null);

        KvEntry kv1 =
                new KvEntry(
                        ChangeType.INSERT,
                        Key.of("k1".getBytes()),
                        valueOf(compactedRow(baseRowType, new Object[] {1, "v11"})),
                        0,
                        NO_SUPERSEDED_VERSION,
                        null);
        KvEntry kv2 =
                new KvEntry(
                        ChangeType.INSERT,
                        Key.of("k2".getBytes()),
                        valueOf(compactedRow(baseRowType, new Object[] {2, "v21"})),
                        1,
                        NO_SUPERSEDED_VERSION,
                        null);
        KvEntry kv3 =
                new KvEntry(
                        ChangeType.UPDATE_AFTER,
                        Key.of("k2".getBytes()),
                        valueOf(compactedRow(baseRowType, new Object[] {2, "v23"})),
                        3,
                        NO_SUPERSEDED_VERSION,
                        kv2);
        List<KvEntry> expectedEntries = Arrays.asList(kv1, kv2, kv3);
        Map<Key, KvEntry> expectedMap = new HashMap<>();
        for (KvEntry kvEntry : expectedEntries) {
            expectedMap.put(kvEntry.getKey(), kvEntry);
        }
        assertThat(kvTablet.getKvPreWriteBuffer().getAllKvEntries()).isEqualTo(expectedEntries);
        assertThat(kvTablet.getKvPreWriteBuffer().getKvEntryMap()).isEqualTo(expectedMap);
        assertThat(kvTablet.getKvPreWriteBuffer().getMaxLSN()).isEqualTo(3);

        // the second batch will be ignored.
        assertThatThrownBy(() -> kvTablet.putAsLeader(kvRecordBatch2, null))
                .isInstanceOf(OutOfOrderSequenceException.class)
                .hasMessageContaining(
                        "Out of order batch sequence for writer 100 at offset 8 in table-bucket "
                                + "TableBucket{tableId=0, bucket=587113} : 3 (incoming batch seq.), 0 (current batch seq.)");
        assertThat(kvTablet.getKvPreWriteBuffer().getAllKvEntries()).isEqualTo(expectedEntries);
        assertThat(kvTablet.getKvPreWriteBuffer().getKvEntryMap()).isEqualTo(expectedMap);
        assertThat(kvTablet.getKvPreWriteBuffer().getMaxLSN()).isEqualTo(3);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testFirstRowMergeEngine(boolean doProjection) throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("table.merge-engine", "first_row");
        String tableName =
                "test_first_row_merge_engine_" + (doProjection ? "projection" : "no_projection");
        TablePath tablePath = TablePath.of("testDb", tableName);
        initLogTabletAndKvTablet(tablePath, DATA1_SCHEMA_PK, config);
        RowType rowType = DATA1_SCHEMA_PK.getRowType();
        ProjectionPushdownCache projectionCache = new ProjectionPushdownCache();
        FileLogProjection logProjection = null;
        if (doProjection) {
            logProjection = new FileLogProjection(projectionCache);
            logProjection.setCurrentProjection(
                    0L, schemaGetter, DEFAULT_COMPRESSION, new int[] {0}, Collections.emptyMap());
        }

        RowType readLogRowType = doProjection ? rowType.project(new int[] {0}) : rowType;

        List<KvRecord> kvData1 =
                Arrays.asList(
                        kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, "v11"}),
                        kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v21"}),
                        kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v23"}));
        KvRecordBatch kvRecordBatch1 = kvRecordBatchFactory.ofRecords(kvData1);
        kvTablet.putAsLeader(kvRecordBatch1, null);
        long endOffset = logTablet.localLogEndOffset();
        LogRecords actualLogRecords = readLogRecords(logTablet, 0L, logProjection);
        MemoryLogRecords expectedLogs =
                logRecords(
                        readLogRowType,
                        0,
                        Arrays.asList(ChangeType.INSERT, ChangeType.INSERT),
                        doProjection
                                ? Arrays.asList(new Object[] {1}, new Object[] {2})
                                : Arrays.asList(new Object[] {1, "v11"}, new Object[] {2, "v21"}));
        assertThatLogRecords(actualLogRecords)
                .withSchema(readLogRowType)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(!doProjection)
                .isEqualTo(expectedLogs);

        // append some new batches which will not generate only cdc logs, but the endOffset will be
        // updated.
        int emptyBatchCount = 3;
        long offsetBefore = endOffset;
        for (int i = 0; i < emptyBatchCount; i++) {
            List<KvRecord> kvData2 =
                    Arrays.asList(
                            kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, "v111"}),
                            kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v222"}),
                            kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v233"}));
            KvRecordBatch kvRecordBatch2 = kvRecordBatchFactory.ofRecords(kvData2);
            kvTablet.putAsLeader(kvRecordBatch2, null);
            endOffset = logTablet.localLogEndOffset();
            assertThat(endOffset).isEqualTo(offsetBefore + i + 1);
            MemoryLogRecords emptyLogs =
                    logRecords(
                            readLogRowType,
                            offsetBefore + i,
                            Collections.emptyList(),
                            Collections.emptyList());
            MultiBytesView bytesView =
                    MultiBytesView.builder()
                            .addBytes(
                                    expectedLogs.getMemorySegment(), 0, expectedLogs.sizeInBytes())
                            .addBytes(emptyLogs.getMemorySegment(), 0, emptyLogs.sizeInBytes())
                            .build();
            expectedLogs = MemoryLogRecords.pointToBytesView(bytesView);

            actualLogRecords = readLogRecords(logTablet, 0, logProjection);
            assertThatLogRecords(actualLogRecords)
                    .withSchema(readLogRowType)
                    .withSchemaGetter(schemaGetter)
                    .assertCheckSum(!doProjection)
                    .isEqualTo(expectedLogs);
        }

        List<KvRecord> kvData3 =
                Arrays.asList(
                        kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v22"}),
                        kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, "v21"}),
                        kvRecordFactory.ofRecord("k1".getBytes(), null),
                        kvRecordFactory.ofRecord("k3".getBytes(), new Object[] {3, "v31"}));
        KvRecordBatch kvRecordBatch3 = kvRecordBatchFactory.ofRecords(kvData3);
        kvTablet.putAsLeader(kvRecordBatch3, null);

        expectedLogs =
                logRecords(
                        readLogRowType,
                        endOffset,
                        Collections.singletonList(ChangeType.INSERT),
                        Collections.singletonList(
                                doProjection ? new Object[] {3} : new Object[] {3, "v31"}));
        actualLogRecords = readLogRecords(logTablet, endOffset, logProjection);
        assertThatLogRecords(actualLogRecords)
                .withSchema(readLogRowType)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(!doProjection)
                .isEqualTo(expectedLogs);

        // Test schema evolution.
        schemaGetter.updateLatestSchemaInfo(new SchemaInfo(DATA2_SCHEMA, 2));
        readLogRowType = doProjection ? DATA2_ROW_TYPE.project(new int[] {0}) : DATA2_ROW_TYPE;
        if (doProjection) {
            logProjection = new FileLogProjection(projectionCache);
            logProjection.setCurrentProjection(
                    0L, schemaGetter, DEFAULT_COMPRESSION, new int[] {0}, Collections.emptyMap());
        }

        // schema evolution case 1 :insert with data with schema 2
        KvRecordTestUtils.KvRecordBatchFactory batchFactoryOfSchema2 =
                KvRecordTestUtils.KvRecordBatchFactory.of(2);
        KvRecordTestUtils.KvRecordFactory recordFactory =
                KvRecordTestUtils.KvRecordFactory.of(DATA2_ROW_TYPE);

        KvRecordBatch kvData4 =
                batchFactoryOfSchema2.ofRecords(
                        recordFactory.ofRecord("k3".getBytes(), new Object[] {3, "v41", "c1"}),
                        recordFactory.ofRecord("k4".getBytes(), new Object[] {4, "v41", "c2"}));
        endOffset = logTablet.localLogEndOffset();
        kvTablet.putAsLeader(kvData4, null);
        expectedLogs =
                logRecords(
                        readLogRowType,
                        endOffset,
                        Collections.singletonList(ChangeType.INSERT),
                        Collections.singletonList(
                                doProjection ? new Object[] {4} : new Object[] {4, "v41", "c2"}),
                        (short) 2);
        actualLogRecords = readLogRecords(logTablet, endOffset, logProjection);
        assertThatLogRecords(actualLogRecords)
                .withSchema(readLogRowType)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(!doProjection)
                .isEqualTo(expectedLogs);

        // schema evolution case 2 :insert with data with old schema 1.
        KvRecordBatch kvData5 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k4".getBytes(), new Object[] {4, "v51"}),
                        kvRecordFactory.ofRecord("k5".getBytes(), new Object[] {5, "v51"}));
        endOffset = logTablet.localLogEndOffset();
        kvTablet.putAsLeader(kvData5, null);
        expectedLogs =
                logRecords(
                        readLogRowType,
                        endOffset,
                        Collections.singletonList(ChangeType.INSERT),
                        Collections.singletonList(
                                doProjection ? new Object[] {5} : new Object[] {5, "v51", null}),
                        (short) 2);
        actualLogRecords = readLogRecords(logTablet, endOffset, logProjection);
        assertThatLogRecords(actualLogRecords)
                .withSchema(readLogRowType)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(!doProjection)
                .isEqualTo(expectedLogs);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testVersionRowMergeEngine(boolean doProjection) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .withComment("a is first column")
                        .column("b", DataTypes.INT())
                        .withComment("b is second column")
                        .primaryKey("a")
                        .build();

        Schema newSchema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .withComment("a is first column")
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.STRING())
                        .withComment("c is third column")
                        .build();
        Map<String, String> config = new HashMap<>();
        config.put("table.merge-engine", "versioned");
        config.put("table.merge-engine.versioned.ver-column", "b");
        String tableName =
                "test_versioned_row_merge_engine_"
                        + (doProjection ? "projection" : "no_projection");
        TablePath tablePath = TablePath.of("testDb", tableName);
        initLogTabletAndKvTablet(tablePath, schema, config);
        RowType rowType = schema.getRowType();
        KvRecordTestUtils.KvRecordFactory kvRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(rowType);

        ProjectionPushdownCache projectionCache = new ProjectionPushdownCache();
        FileLogProjection logProjection = null;
        if (doProjection) {
            logProjection = new FileLogProjection(projectionCache);
            logProjection.setCurrentProjection(
                    0L, schemaGetter, DEFAULT_COMPRESSION, new int[] {0}, Collections.emptyMap());
        }
        RowType readLogRowType = doProjection ? rowType.project(new int[] {0}) : rowType;

        List<KvRecord> kvData1 =
                Arrays.asList(
                        kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, 1000}),
                        kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, 1000}),
                        kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, 1001}));
        KvRecordBatch kvRecordBatch1 = kvRecordBatchFactory.ofRecords(kvData1);
        kvTablet.putAsLeader(kvRecordBatch1, null);

        long endOffset = logTablet.localLogEndOffset();
        LogRecords actualLogRecords = readLogRecords(logTablet, 0L, logProjection);
        MemoryLogRecords expectedLogs =
                logRecords(
                        readLogRowType,
                        0,
                        Arrays.asList(
                                ChangeType.INSERT,
                                ChangeType.INSERT,
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER),
                        doProjection
                                ? Arrays.asList(
                                        new Object[] {1},
                                        new Object[] {2},
                                        new Object[] {2},
                                        new Object[] {2})
                                : Arrays.asList(
                                        new Object[] {1, 1000},
                                        new Object[] {2, 1000},
                                        new Object[] {2, 1000},
                                        new Object[] {2, 1001}));
        assertThatLogRecords(actualLogRecords)
                .withSchema(readLogRowType)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(!doProjection)
                .isEqualTo(expectedLogs);

        // append some new batches which will not generate only cdc logs, but the endOffset will be
        // updated.
        int emptyBatchCount = 3;
        long offsetBefore = endOffset;
        for (int i = 0; i < emptyBatchCount; i++) {
            List<KvRecord> kvData2 =
                    Arrays.asList(
                            kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, 999}),
                            kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, 998}));
            KvRecordBatch kvRecordBatch2 = kvRecordBatchFactory.ofRecords(kvData2);
            kvTablet.putAsLeader(kvRecordBatch2, null);
            endOffset = logTablet.localLogEndOffset();
            assertThat(endOffset).isEqualTo(offsetBefore + i + 1);

            MemoryLogRecords emptyLogs =
                    logRecords(
                            readLogRowType,
                            offsetBefore + i,
                            Collections.emptyList(),
                            Collections.emptyList());
            MultiBytesView bytesView =
                    MultiBytesView.builder()
                            .addBytes(
                                    expectedLogs.getMemorySegment(), 0, expectedLogs.sizeInBytes())
                            .addBytes(emptyLogs.getMemorySegment(), 0, emptyLogs.sizeInBytes())
                            .build();
            expectedLogs = MemoryLogRecords.pointToBytesView(bytesView);
        }
        actualLogRecords = readLogRecords(logTablet, 0, logProjection);
        assertThatLogRecords(actualLogRecords)
                .withSchema(readLogRowType)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(!doProjection)
                .isEqualTo(expectedLogs);

        List<KvRecord> kvData3 =
                Arrays.asList(
                        kvRecordFactory.ofRecord(
                                "k2".getBytes(), new Object[] {2, 1000}), // not update
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 1001}), // -U , +U
                        kvRecordFactory.ofRecord("k1".getBytes(), null), // not update
                        kvRecordFactory.ofRecord("k3".getBytes(), new Object[] {3, 1000})); // +I
        KvRecordBatch kvRecordBatch3 = kvRecordBatchFactory.ofRecords(kvData3);
        kvTablet.putAsLeader(kvRecordBatch3, null);

        expectedLogs =
                logRecords(
                        readLogRowType,
                        endOffset,
                        Arrays.asList(
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER,
                                ChangeType.INSERT),
                        doProjection
                                ? Arrays.asList(
                                        new Object[] {1}, new Object[] {1}, new Object[] {3})
                                : Arrays.asList(
                                        new Object[] {1, 1000},
                                        new Object[] {1, 1001},
                                        new Object[] {3, 1000}));
        actualLogRecords = readLogRecords(logTablet, endOffset, logProjection);
        assertThatLogRecords(actualLogRecords)
                .withSchema(readLogRowType)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(!doProjection)
                .isEqualTo(expectedLogs);

        // Test schema evolution.
        schemaGetter.updateLatestSchemaInfo(new SchemaInfo(newSchema, 2));
        RowType newSchemaLogRowType =
                doProjection
                        ? newSchema.getRowType().project(new int[] {0})
                        : newSchema.getRowType();
        if (doProjection) {
            logProjection = new FileLogProjection(projectionCache);
            logProjection.setCurrentProjection(
                    0L, schemaGetter, DEFAULT_COMPRESSION, new int[] {0}, Collections.emptyMap());
        }

        // schema evolution case 1 :insert with data with new schema
        KvRecordTestUtils.KvRecordBatchFactory batchFactoryOfBroadenSchema =
                KvRecordTestUtils.KvRecordBatchFactory.of(2);
        KvRecordTestUtils.KvRecordFactory recordFactoryOfBroadenSchema =
                KvRecordTestUtils.KvRecordFactory.of(newSchema.getRowType());
        KvRecordBatch kvRecordBatch4 =
                batchFactoryOfBroadenSchema.ofRecords(
                        recordFactoryOfBroadenSchema.ofRecord(
                                "k1".getBytes(), new Object[] {1, 1002, "a"}));
        endOffset = logTablet.localLogEndOffset();
        kvTablet.putAsLeader(kvRecordBatch4, null);
        expectedLogs =
                logRecords(
                        newSchemaLogRowType,
                        endOffset,
                        Arrays.asList(ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                        doProjection
                                ? Arrays.asList(new Object[] {1}, new Object[] {1})
                                : Arrays.asList(
                                        new Object[] {1, 1001, null}, new Object[] {1, 1002, "a"}),
                        (short) 2);
        actualLogRecords = readLogRecords(logTablet, endOffset, logProjection);
        assertThatLogRecords(actualLogRecords)
                .withSchema(newSchemaLogRowType)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(!doProjection)
                .isEqualTo(expectedLogs);

        // schema evolution case 1 :insert with data with old schema
        KvRecordBatch kvRecordBatch5 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, 1003}));
        endOffset = logTablet.localLogEndOffset();
        kvTablet.putAsLeader(kvRecordBatch5, null);
        expectedLogs =
                logRecords(
                        newSchemaLogRowType,
                        endOffset,
                        Arrays.asList(ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                        doProjection
                                ? Arrays.asList(new Object[] {1}, new Object[] {1})
                                : Arrays.asList(
                                        new Object[] {1, 1002, "a"}, new Object[] {1, 1003, null}),
                        (short) 2);
        actualLogRecords = readLogRecords(logTablet, endOffset, logProjection);
        assertThatLogRecords(actualLogRecords)
                .withSchema(newSchemaLogRowType)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(!doProjection)
                .isEqualTo(expectedLogs);
    }

    @Test
    void testAggregateMergeEngine() throws Exception {
        // Create schema with aggregate-able fields
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("count", DataTypes.BIGINT(), AggFunctions.SUM())
                        .column("max_val", DataTypes.INT(), AggFunctions.MAX())
                        .column("name", DataTypes.STRING(), AggFunctions.LAST_VALUE())
                        .primaryKey("a")
                        .build();

        Map<String, String> config = new HashMap<>();
        config.put("table.merge-engine", "aggregation");

        TablePath tablePath = TablePath.of("testDb", "test_aggregate_merge_engine");
        initLogTabletAndKvTablet(tablePath, schema, config);
        RowType rowType = schema.getRowType();
        KvRecordTestUtils.KvRecordFactory kvRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(rowType);

        // First batch: insert two records
        List<KvRecord> kvData1 =
                Arrays.asList(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 10L, 100, "Alice"}),
                        kvRecordFactory.ofRecord(
                                "k2".getBytes(), new Object[] {2, 20L, 200, "Bob"}));
        KvRecordBatch kvRecordBatch1 = kvRecordBatchFactory.ofRecords(kvData1);
        kvTablet.putAsLeader(kvRecordBatch1, null);

        long endOffset = logTablet.localLogEndOffset();
        LogRecords actualLogRecords = readLogRecords(logTablet, 0L, null);
        MemoryLogRecords expectedLogs =
                logRecords(
                        rowType,
                        0,
                        Arrays.asList(ChangeType.INSERT, ChangeType.INSERT),
                        Arrays.asList(
                                new Object[] {1, 10L, 100, "Alice"},
                                new Object[] {2, 20L, 200, "Bob"}));
        assertThatLogRecords(actualLogRecords)
                .withSchema(rowType)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);

        // Second batch: update same keys with aggregation
        // k1: count 10+15=25, max_val max(100,150)=150, name="Alice2"
        // k2: count 20+25=45, max_val max(200,180)=200, name="Bob2"
        List<KvRecord> kvData2 =
                Arrays.asList(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 15L, 150, "Alice2"}),
                        kvRecordFactory.ofRecord(
                                "k2".getBytes(), new Object[] {2, 25L, 180, "Bob2"}));
        KvRecordBatch kvRecordBatch2 = kvRecordBatchFactory.ofRecords(kvData2);
        kvTablet.putAsLeader(kvRecordBatch2, null);

        // Aggregate merge engine produces UPDATE_BEFORE and UPDATE_AFTER
        expectedLogs =
                logRecords(
                        rowType,
                        endOffset,
                        Arrays.asList(
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER,
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER),
                        Arrays.asList(
                                new Object[] {1, 10L, 100, "Alice"},
                                new Object[] {1, 25L, 150, "Alice2"},
                                new Object[] {2, 20L, 200, "Bob"},
                                new Object[] {2, 45L, 200, "Bob2"}));
        actualLogRecords = readLogRecords(logTablet, endOffset, null);
        assertThatLogRecords(actualLogRecords)
                .withSchema(rowType)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);

        // Third batch: insert new k3 only
        endOffset = logTablet.localLogEndOffset();
        List<KvRecord> kvData3 =
                Arrays.asList(
                        kvRecordFactory.ofRecord(
                                "k3".getBytes(), new Object[] {3, 30L, 300, "Charlie"}));
        KvRecordBatch kvRecordBatch3 = kvRecordBatchFactory.ofRecords(kvData3);
        kvTablet.putAsLeader(kvRecordBatch3, null);

        expectedLogs =
                logRecords(
                        rowType,
                        endOffset,
                        Collections.singletonList(ChangeType.INSERT),
                        Collections.singletonList(new Object[] {3, 30L, 300, "Charlie"}));
        actualLogRecords = readLogRecords(logTablet, endOffset, null);
        assertThatLogRecords(actualLogRecords)
                .withSchema(rowType)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);
    }

    @Test
    void testAppendDuplicatedKvBatch() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());
        long writeId = 100L;
        List<KvRecord> kvData1 =
                Arrays.asList(
                        kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, "v11"}),
                        kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v21"}),
                        kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v23"}));
        KvRecordBatch kvRecordBatch = kvRecordBatchFactory.ofRecords(kvData1, writeId, 0);
        kvTablet.putAsLeader(kvRecordBatch, null);
        assertThat(kvTablet.getKvPreWriteBuffer().getMaxLSN()).isEqualTo(3);

        // append a duplicated kv batch (with same writerId and batchSequenceId).
        // This situation occurs when the client sends a KV batch of data to server, the server
        // successfully ack the cdc log, but a network error occurs while returning the success
        // response to client. The client will re-send this batch.
        kvTablet.putAsLeader(kvRecordBatch, null);
        assertThat(kvTablet.getKvPreWriteBuffer().getMaxLSN()).isEqualTo(3);

        // append a duplicated kv batch again.
        kvTablet.putAsLeader(kvRecordBatch, null);
        assertThat(kvTablet.getKvPreWriteBuffer().getMaxLSN()).isEqualTo(3);

        // append a new batch, the max LSN should be updated.
        KvRecordBatch kvRecordBatch2 = kvRecordBatchFactory.ofRecords(kvData1, writeId, 1);
        kvTablet.putAsLeader(kvRecordBatch2, null);
        assertThat(kvTablet.getKvPreWriteBuffer().getMaxLSN()).isEqualTo(9);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testWalModeChangelogImageNoUpdateBefore(boolean deletionVectors) throws Exception {
        // WAL mode - no UPDATE_BEFORE. With default merge engine and full row update,
        // optimization converts INSERT to UPDATE_AFTER
        Map<String, String> config = new HashMap<>();
        config.put("table.changelog.image", "WAL");
        if (deletionVectors) {
            config.put(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key(), "true");
            config.put(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(), "2");
        }
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, config);
        RowType rowType = DATA1_SCHEMA_PK.getRowType();

        // Insert two records
        List<KvRecord> kvData1 =
                Arrays.asList(
                        kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, "v11"}),
                        kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v21"}));
        KvRecordBatch kvRecordBatch1 = kvRecordBatchFactory.ofRecords(kvData1);
        kvTablet.putAsLeader(kvRecordBatch1, null);
        long endOffset = logTablet.localLogEndOffset();

        Statistics nativeStatistics = kvTablet.getRocksDBKv().getStatistics();
        assertThat(nativeStatistics.getTickerCount(TickerType.NUMBER_MULTIGET_CALLS)).isZero();
        assertThat(nativeStatistics.getTickerCount(TickerType.NUMBER_KEYS_READ)).isZero();

        // Verify inserts produce +U (optimization in WAL mode with default merge engine and full
        // row update)
        LogRecords actualLogRecords = readLogRecords();
        MemoryLogRecords expectedLogs =
                logRecords(
                        0L,
                        Arrays.asList(ChangeType.UPDATE_AFTER, ChangeType.UPDATE_AFTER),
                        Arrays.asList(new Object[] {1, "v11"}, new Object[] {2, "v21"}));
        checkEqual(actualLogRecords, Collections.singletonList(expectedLogs));

        // Update the records - should only produce UPDATE_AFTER, no UPDATE_BEFORE
        List<KvRecord> kvData2 =
                Arrays.asList(
                        kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, "v12"}),
                        kvRecordFactory.ofRecord("k2".getBytes(), new Object[] {2, "v22"}));
        KvRecordBatch kvRecordBatch2 = kvRecordBatchFactory.ofRecords(kvData2);
        kvTablet.putAsLeader(kvRecordBatch2, null);

        // Verify updates only produce +U, not -U
        actualLogRecords = readLogRecords(endOffset);
        expectedLogs =
                logRecords(
                        endOffset,
                        Arrays.asList(ChangeType.UPDATE_AFTER, ChangeType.UPDATE_AFTER),
                        Arrays.asList(new Object[] {1, "v12"}, new Object[] {2, "v22"}));
        checkEqual(actualLogRecords, Collections.singletonList(expectedLogs));
        endOffset = logTablet.localLogEndOffset();

        // Delete one record - should still produce DELETE
        List<KvRecord> kvData3 =
                Collections.singletonList(kvRecordFactory.ofRecord("k1".getBytes(), null));
        KvRecordBatch kvRecordBatch3 = kvRecordBatchFactory.ofRecords(kvData3);
        kvTablet.putAsLeader(kvRecordBatch3, null);

        // Verify delete produces -D
        actualLogRecords = readLogRecords(endOffset);
        expectedLogs =
                logRecords(
                        endOffset,
                        Collections.singletonList(ChangeType.DELETE),
                        Collections.singletonList(new Object[] {1, "v12"}));
        checkEqual(actualLogRecords, Collections.singletonList(expectedLogs));

        // Verify KV store has correct final state
        assertThat(kvTablet.getKvPreWriteBuffer().get(Key.of("k1".getBytes()))).isNotNull();
        BinaryValue latest =
                new BinaryValue(schemaId, compactedRow(rowType, new Object[] {2, "v22"}));
        assertThat(kvTablet.getKvPreWriteBuffer().get(Key.of("k2".getBytes())))
                .isEqualTo(
                        Value.of(
                                deletionVectors
                                        ? ValueEncoder.forLayout(KvValueLayout.TAGGED)
                                                .encodeValue(latest, 3L)
                                        : ValueEncoder.forLayout(KvValueLayout.PLAIN)
                                                .encodeValue(latest)));
    }

    @Test
    void testWalModeChangelogImageNoUpdateBeforeWithPartialUpdate() throws Exception {
        // WAL mode with partial update - INSERT produces INSERT, UPDATE produces UPDATE_AFTER
        // only (no optimization applied)
        Map<String, String> config = new HashMap<>();
        config.put("table.changelog.image", "WAL");
        initLogTabletAndKvTablet(DATA2_SCHEMA, config);
        RowType rowType = DATA2_SCHEMA.getRowType();
        KvRecordTestUtils.KvRecordFactory data2kvRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(rowType);

        // Insert with partial columns (column a only)
        KvRecordBatch kvRecordBatch1 =
                kvRecordBatchFactory.ofRecords(
                        data2kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, null, null}));
        kvTablet.putAsLeader(kvRecordBatch1, new int[] {0});

        long endOffset = logTablet.localLogEndOffset();
        // Verify insert produces +I (partial update goes through normal path)
        LogRecords actualLogRecords = readLogRecords();
        MemoryLogRecords expectedLogs =
                logRecords(
                        rowType,
                        0L,
                        Collections.singletonList(ChangeType.INSERT),
                        Collections.singletonList(new Object[] {1, null, null}));
        checkEqual(actualLogRecords, Collections.singletonList(expectedLogs), rowType);

        // Update with partial columns (column b)
        KvRecordBatch kvRecordBatch2 =
                kvRecordBatchFactory.ofRecords(
                        data2kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, "v1", null}));
        kvTablet.putAsLeader(kvRecordBatch2, new int[] {0, 1});

        endOffset = logTablet.localLogEndOffset();
        // Verify update only produces +U (no -U since using WAL mode)
        actualLogRecords = readLogRecords(endOffset - 1);
        expectedLogs =
                logRecords(
                        rowType,
                        endOffset - 1,
                        Collections.singletonList(ChangeType.UPDATE_AFTER),
                        Collections.singletonList(new Object[] {1, "v1", null}));
        checkEqual(actualLogRecords, Collections.singletonList(expectedLogs), rowType);

        // Update with partial columns (column c) - column b value should be retained
        KvRecordBatch kvRecordBatch3 =
                kvRecordBatchFactory.ofRecords(
                        data2kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, null, "hello"}));
        kvTablet.putAsLeader(kvRecordBatch3, new int[] {0, 2});

        // Verify update produces +U with column b retained as "v1" and column c set to "hello"
        actualLogRecords = readLogRecords(endOffset);
        expectedLogs =
                logRecords(
                        rowType,
                        endOffset,
                        Collections.singletonList(ChangeType.UPDATE_AFTER),
                        Collections.singletonList(new Object[] {1, "v1", "hello"}));
        checkEqual(actualLogRecords, Collections.singletonList(expectedLogs), rowType);
    }

    private LogRecords readLogRecords() throws Exception {
        return readLogRecords(0L);
    }

    private LogRecords readLogRecords(long startOffset) throws Exception {
        return readLogRecords(logTablet, startOffset);
    }

    private LogRecords readLogRecords(LogTablet logTablet, long startOffset) throws Exception {
        return readLogRecords(logTablet, startOffset, null);
    }

    private LogRecords readLogRecords(
            LogTablet logTablet, long startOffset, @Nullable FileLogProjection projection)
            throws Exception {
        return logTablet
                .read(
                        startOffset,
                        Integer.MAX_VALUE,
                        FetchIsolation.LOG_END,
                        false,
                        projection,
                        null)
                .getRecords();
    }

    private MemoryLogRecords logRecords(
            long baseOffset, List<ChangeType> changeTypes, List<Object[]> values) throws Exception {
        return logRecords(baseRowType, baseOffset, changeTypes, values);
    }

    private MemoryLogRecords logRecords(
            RowType rowType, long baseOffset, List<ChangeType> changeTypes, List<Object[]> values)
            throws Exception {
        return logRecords(rowType, baseOffset, changeTypes, values, DEFAULT_SCHEMA_ID);
    }

    private MemoryLogRecords logRecords(
            RowType rowType,
            long baseOffset,
            List<ChangeType> changeTypes,
            List<Object[]> values,
            short schemaId)
            throws Exception {
        return createBasicMemoryLogRecords(
                rowType,
                schemaId,
                baseOffset,
                -1L,
                CURRENT_LOG_MAGIC_VALUE,
                NO_WRITER_ID,
                NO_BATCH_SEQUENCE,
                changeTypes,
                values,
                LogFormat.ARROW,
                DEFAULT_COMPRESSION);
    }

    @Test
    void testSkipUnchangedUpsertAfterSchemaEvolution() throws Exception {
        Map<String, String> tableConfig = new HashMap<>();
        tableConfig.put(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key(), "true");
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, tableConfig);

        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1", new Object[] {1, "value"})),
                null);

        Schema newSchema =
                Schema.newBuilder()
                        .fromSchema(DATA1_SCHEMA_PK)
                        .column("added", DataTypes.STRING())
                        .build();
        short newSchemaId = (short) (schemaId + 1);
        schemaGetter.updateLatestSchemaInfo(new SchemaInfo(newSchema, newSchemaId));
        KvRecordTestUtils.KvRecordFactory newRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(newSchema.getRowType());
        KvRecordTestUtils.KvRecordBatchFactory newBatchFactory =
                KvRecordTestUtils.KvRecordBatchFactory.of(newSchemaId);
        KvRecord newRecord = newRecordFactory.ofRecord("k1", new Object[] {1, "value", null});

        long beforeUpdate = logTablet.localLogEndOffset();
        kvTablet.putAsLeader(newBatchFactory.ofRecords(newRecord), null);
        assertThatLogRecords(readLogRecords(beforeUpdate))
                .withSchema(newSchema.getRowType())
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(
                        logRecords(
                                newSchema.getRowType(),
                                beforeUpdate,
                                Arrays.asList(ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                                Arrays.asList(
                                        new Object[] {1, "value", null},
                                        new Object[] {1, "value", null}),
                                newSchemaId));

        long beforeUnchanged = logTablet.localLogEndOffset();
        kvTablet.putAsLeader(newBatchFactory.ofRecords(newRecord), null);
        int recordCount = 0;
        for (LogRecordBatch batch : readLogRecords(beforeUnchanged).batches()) {
            recordCount += batch.getRecordCount();
        }
        assertThat(recordCount).isZero();
    }

    @Test
    void testSkipUnchangedUpsertsWithinBatch() throws Exception {
        Map<String, String> tableConfig = new HashMap<>();
        tableConfig.put(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key(), "true");
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, tableConfig);

        KvRecord record = kvRecordFactory.ofRecord("k1", new Object[] {1, "value"});
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(record, record), null);

        int recordCount = 0;
        for (LogRecordBatch batch : readLogRecords().batches()) {
            recordCount += batch.getRecordCount();
        }
        assertThat(recordCount).isEqualTo(1);
    }

    @Test
    void testSkipUnchangedUpsertRejectsOverwrite() throws Exception {
        Map<String, String> tableConfig = new HashMap<>();
        tableConfig.put(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key(), "true");
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, tableConfig);

        KvRecord record = kvRecordFactory.ofRecord("k1", new Object[] {1, "value"});
        assertThatThrownBy(
                        () ->
                                kvTablet.putAsLeader(
                                        kvRecordBatchFactory.ofRecords(record),
                                        null,
                                        MergeMode.OVERWRITE))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("MergeMode.OVERWRITE cannot be used");
    }

    private void checkEqual(
            LogRecords actaulLogRecords, List<MemoryLogRecords> expectedLogs, RowType rowType) {
        LogTestBase.assertLogRecordsListEquals(
                expectedLogs, actaulLogRecords, rowType, schemaGetter);
    }

    private void checkEqual(LogRecords actaulLogRecords, List<MemoryLogRecords> expectedLogs) {
        LogTestBase.assertLogRecordsListEquals(
                expectedLogs, actaulLogRecords, baseRowType, schemaGetter);
    }

    private Value valueOf(BinaryRow row) {
        return Value.of(ValueEncoder.encodeValue(schemaId, row));
    }

    @Test
    void testPutAsLeaderRejectsCurrentBatchThatExceedsFlushBudget() throws Exception {
        conf.set(ConfigOptions.KV_WRITE_BUFFER_SIZE, MemorySize.parse("1kb"));
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());

        char[] chars = new char[64 * 1024];
        Arrays.fill(chars, 'x');
        KvRecordBatch largeBatch =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "large-key".getBytes(), new Object[] {1, new String(chars)}));

        assertThat(largeBatch.sizeInBytes()).isGreaterThan(18 * 1024);
        assertThatThrownBy(() -> kvTablet.putAsLeader(largeBatch, null))
                .isInstanceOf(StorageBackpressureException.class);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(0L);
    }

    @Test
    void testSuccessfulNonEmptyFlushClearsWriteRejectionAdmission() throws Exception {
        ManualKvFlushScheduler manualScheduler = new ManualKvFlushScheduler(conf);
        PhysicalTablePath physicalTablePath = PhysicalTablePath.of(TablePath.of("testDb", "t1"));
        schemaGetter = new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA_PK, schemaId));
        logTablet = createLogTablet(tempLogDir, 0L, physicalTablePath);
        kvTablet =
                createKvTablet(
                        physicalTablePath,
                        logTablet.getTableBucket(),
                        logTablet,
                        tmpKvDir,
                        schemaGetter,
                        new HashMap<>(),
                        manualScheduler);

        byte[] key = "k1".getBytes();
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(key, new Object[] {1, "a"})),
                null);
        long flushOffset = logTablet.localLogEndOffset();

        kvTablet.getRocksDBKv().recordWriteRejected();
        assertThat(kvTablet.getRocksDBKv().wouldExceedFlushBudget(0)).isTrue();

        // Run a real non-empty flush through the scheduler path; its successful RocksDB write
        // must clear the raised write-rejection admission.
        kvTablet.requestFlush(flushOffset, NOPErrorHandler.INSTANCE);
        kvTablet.runScheduledFlush();

        assertThat(kvTablet.getFlushedLogOffset()).isEqualTo(flushOffset);
        assertThat(kvTablet.getRocksDBKv().wouldExceedFlushBudget(0)).isFalse();
    }

    @Test
    void testOrphanedPreparedFlushEntriesAreRetried() throws Exception {
        ManualKvFlushScheduler manualScheduler = new ManualKvFlushScheduler(conf);
        PhysicalTablePath physicalTablePath = PhysicalTablePath.of(TablePath.of("testDb", "t1"));
        schemaGetter = new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA_PK, schemaId));
        logTablet = createLogTablet(tempLogDir, 0L, physicalTablePath);
        kvTablet =
                createKvTablet(
                        physicalTablePath,
                        logTablet.getTableBucket(),
                        logTablet,
                        tmpKvDir,
                        schemaGetter,
                        new HashMap<>(),
                        manualScheduler);

        byte[] key = "k1".getBytes();
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(key, new Object[] {1, "a"})),
                null);
        long flushOffset = logTablet.localLogEndOffset();

        kvTablet.requestFlush(flushOffset, NOPErrorHandler.INSTANCE);
        kvTablet.getKvPreWriteBuffer().prepareFlush(flushOffset);
        kvTablet.runScheduledFlush();

        assertThat(kvTablet.getFlushState()).isEqualTo(KvTablet.FlushState.STORAGE_BLOCKED);
        assertThat(manualScheduler.retryCount).isEqualTo(1);
        assertThat(kvTablet.getKvPreWriteBuffer().pendingFlushBytes()).isGreaterThan(0);
    }

    @Test
    void testScheduledFlushWritesLargePreparedRangeInSegments() throws Exception {
        ManualKvFlushScheduler manualScheduler = new ManualKvFlushScheduler(conf);
        PhysicalTablePath physicalTablePath = PhysicalTablePath.of(TablePath.of("testDb", "t1"));
        schemaGetter = new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA_PK, schemaId));
        logTablet = createLogTablet(tempLogDir, 0L, physicalTablePath);
        kvTablet =
                createKvTablet(
                        physicalTablePath,
                        logTablet.getTableBucket(),
                        logTablet,
                        tmpKvDir,
                        schemaGetter,
                        new HashMap<>(),
                        manualScheduler);

        // The 500-entry budget groups complete 400-entry batches into writes of 800 and 400.
        int recordCount = 1200;
        List<KvRecord> records = new ArrayList<>(recordCount);
        for (int i = 0; i < recordCount; i++) {
            records.add(kvRecordFactory.ofRecord("key" + i, new Object[] {i, "v" + i}));
        }
        for (int start = 0; start < recordCount; start += 400) {
            kvTablet.putAsLeader(
                    kvRecordBatchFactory.ofRecords(records.subList(start, start + 400)), null);
        }
        AtomicInteger nativeWrites = new AtomicInteger();
        kvTablet.setBeforeNativeWrite(nativeWrites::incrementAndGet);
        long flushOffset = logTablet.localLogEndOffset();

        kvTablet.requestFlush(flushOffset, NOPErrorHandler.INSTANCE);
        kvTablet.runScheduledFlush();

        assertThat(nativeWrites.get()).isEqualTo(2);
        assertThat(kvTablet.getFlushedLogOffset()).isEqualTo(flushOffset);
        assertThat(kvTablet.getRowCount()).isEqualTo(recordCount);
        assertThat(kvTablet.getKvPreWriteBuffer().pendingFlushBytes()).isEqualTo(0);
        assertThat(kvTablet.getFlushState()).isEqualTo(KvTablet.FlushState.IDLE);
        // Spot-check that data of every segment is readable from RocksDB.
        assertThat(
                        kvTablet.multiGet(
                                Arrays.asList(
                                        "key0".getBytes(),
                                        "key600".getBytes(),
                                        "key1199".getBytes())))
                .noneMatch(Objects::isNull);
    }

    @Test
    void testScheduledFlushAttemptsWriteDespiteRocksDbPressureSignal() throws Exception {
        ManualKvFlushScheduler manualScheduler = new ManualKvFlushScheduler(conf);
        PhysicalTablePath physicalTablePath = PhysicalTablePath.of(TablePath.of("testDb", "t1"));
        schemaGetter = new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA_PK, schemaId));
        logTablet = createLogTablet(tempLogDir, 0L, physicalTablePath);
        kvTablet =
                createKvTablet(
                        physicalTablePath,
                        logTablet.getTableBucket(),
                        logTablet,
                        tmpKvDir,
                        schemaGetter,
                        new HashMap<>(),
                        manualScheduler);

        byte[] key = "flush-key".getBytes();
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(key, new Object[] {1, "a"})),
                null);
        long flushOffset = logTablet.localLogEndOffset();

        flushRocksDbL0Files(kvTablet, 18);
        Thread.sleep(20L);

        kvTablet.requestFlush(flushOffset, NOPErrorHandler.INSTANCE);
        kvTablet.runScheduledFlush();

        assertThat(kvTablet.getFlushedLogOffset()).isEqualTo(flushOffset);
        assertThat(kvTablet.getFlushState()).isEqualTo(KvTablet.FlushState.IDLE);
        assertThat(manualScheduler.retryCount).isEqualTo(0);
        assertThat(kvTablet.getKvPreWriteBuffer().pendingFlushBytes()).isEqualTo(0);
    }

    @Test
    void testFlushBackpressureRetryBackoffGrowsAndResetsAfterProgress() throws Exception {
        ManualKvFlushScheduler manualScheduler = new ManualKvFlushScheduler(conf);
        PhysicalTablePath physicalTablePath = PhysicalTablePath.of(TablePath.of("testDb", "t1"));
        schemaGetter = new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA_PK, schemaId));
        logTablet = createLogTablet(tempLogDir, 0L, physicalTablePath);
        kvTablet =
                createKvTablet(
                        physicalTablePath,
                        logTablet.getTableBucket(),
                        logTablet,
                        tmpKvDir,
                        schemaGetter,
                        new HashMap<>(),
                        manualScheduler);

        byte[] key = "k1".getBytes();
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(key, new Object[] {1, "a"})),
                null);
        long flushOffset = logTablet.localLogEndOffset();

        // Model three blocked flush runs: a worker claims each run (RUNNING) and hits storage
        // backpressure, so the backoff grows exponentially.
        kvTablet.setFlushState(KvTablet.FlushState.RUNNING);
        kvTablet.delayScheduledFlush(new StorageBackpressureException("test"));
        kvTablet.setFlushState(KvTablet.FlushState.RUNNING);
        kvTablet.delayScheduledFlush(new StorageBackpressureException("test"));
        kvTablet.setFlushState(KvTablet.FlushState.RUNNING);
        kvTablet.delayScheduledFlush(new StorageBackpressureException("test"));

        assertThat(manualScheduler.retryDelaysMs).containsExactly(100L, 200L, 400L);

        PreparedFlush preparedFlush = kvTablet.getKvPreWriteBuffer().prepareFlush(flushOffset);
        kvTablet.setFlushState(KvTablet.FlushState.RUNNING);
        kvTablet.completeScheduledFlush(preparedFlush);

        kvTablet.setFlushState(KvTablet.FlushState.RUNNING);
        kvTablet.delayScheduledFlush(new StorageBackpressureException("test"));

        assertThat(manualScheduler.retryDelaysMs).containsExactly(100L, 200L, 400L, 100L);
    }

    @Test
    void testBlockedFlushRetryIncludesWritesAppendedBeforeRetry() throws Exception {
        ManualKvFlushScheduler manualScheduler = new ManualKvFlushScheduler(conf);
        PhysicalTablePath physicalTablePath = PhysicalTablePath.of(TablePath.of("testDb", "t1"));
        schemaGetter = new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA_PK, schemaId));
        logTablet = createLogTablet(tempLogDir, 0L, physicalTablePath);
        kvTablet =
                createKvTablet(
                        physicalTablePath,
                        logTablet.getTableBucket(),
                        logTablet,
                        tmpKvDir,
                        schemaGetter,
                        new HashMap<>(),
                        manualScheduler);

        byte[] key = "retry-key".getBytes();
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(key, new Object[] {1, "old"})),
                null);
        long firstFlushOffset = logTablet.localLogEndOffset();
        kvTablet.requestFlush(firstFlushOffset, NOPErrorHandler.INSTANCE);

        PreparedFlush firstAttempt = kvTablet.getKvPreWriteBuffer().prepareFlush(firstFlushOffset);
        kvTablet.abortScheduledFlush(firstAttempt);
        // Model a worker that claimed the queued task (RUNNING) and got blocked by storage.
        kvTablet.setFlushState(KvTablet.FlushState.RUNNING);
        kvTablet.delayScheduledFlush(new StorageBackpressureException("test"));

        assertThat(kvTablet.getFlushState()).isEqualTo(KvTablet.FlushState.STORAGE_BLOCKED);
        assertThat(manualScheduler.retryDelaysMs).containsExactly(100L);

        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(key, new Object[] {1, "new"})),
                null);
        long secondFlushOffset = logTablet.localLogEndOffset();
        kvTablet.requestFlush(secondFlushOffset, NOPErrorHandler.INSTANCE);

        kvTablet.requestFlushRetry();
        assertThat(manualScheduler.enqueueCount).isEqualTo(2);

        kvTablet.runScheduledFlush();

        byte[] expectedValue =
                ValueEncoder.encodeValue(
                        schemaId, compactedRow(baseRowType, new Object[] {1, "new"}));
        assertThat(kvTablet.getFlushedLogOffset()).isEqualTo(secondFlushOffset);
        assertThat(kvTablet.multiGet(Collections.singletonList(key)).get(0).toByteArray())
                .containsExactly(expectedValue);
        assertThat(kvTablet.getKvPreWriteBuffer().pendingFlushBytes()).isEqualTo(0);
        assertThat(kvTablet.getFlushState()).isEqualTo(KvTablet.FlushState.IDLE);
    }

    @Test
    void testStaleScheduledFlushTaskDoesNotRunWhenFlushAlreadyOwned() throws Exception {
        ManualKvFlushScheduler manualScheduler = new ManualKvFlushScheduler(conf);
        PhysicalTablePath physicalTablePath = PhysicalTablePath.of(TablePath.of("testDb", "t1"));
        schemaGetter = new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA_PK, schemaId));
        logTablet = createLogTablet(tempLogDir, 0L, physicalTablePath);
        kvTablet =
                createKvTablet(
                        physicalTablePath,
                        logTablet.getTableBucket(),
                        logTablet,
                        tmpKvDir,
                        schemaGetter,
                        new HashMap<>(),
                        manualScheduler);

        byte[] key = "owned-flush-key".getBytes();
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(key, new Object[] {1, "value"})),
                null);
        long flushOffset = logTablet.localLogEndOffset();
        kvTablet.requestFlush(flushOffset, NOPErrorHandler.INSTANCE);
        kvTablet.setFlushState(KvTablet.FlushState.RUNNING);
        long pendingBefore = kvTablet.getKvPreWriteBuffer().pendingFlushBytes();

        kvTablet.runScheduledFlush();

        assertThat(kvTablet.getFlushedLogOffset()).isEqualTo(0L);
        assertThat(kvTablet.getKvPreWriteBuffer().pendingFlushBytes()).isEqualTo(pendingBefore);
        assertThat(kvTablet.getFlushState()).isEqualTo(KvTablet.FlushState.RUNNING);
        assertThat(manualScheduler.retryCount).isEqualTo(0);
    }

    @Test
    void testPendingFlushRetryDoesNotReviveClosedTablet() throws Exception {
        ManualKvFlushScheduler manualScheduler = new ManualKvFlushScheduler(conf);
        PhysicalTablePath physicalTablePath = PhysicalTablePath.of(TablePath.of("testDb", "t1"));
        schemaGetter = new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA_PK, schemaId));
        logTablet = createLogTablet(tempLogDir, 0L, physicalTablePath);
        kvTablet =
                createKvTablet(
                        physicalTablePath,
                        logTablet.getTableBucket(),
                        logTablet,
                        tmpKvDir,
                        schemaGetter,
                        new HashMap<>(),
                        manualScheduler);

        kvTablet.setFlushState(KvTablet.FlushState.STORAGE_BLOCKED);
        kvTablet.close();

        // Model the delayed retry timer callback firing after the tablet was closed: it must not
        // re-enqueue the tablet.
        kvTablet.requestFlushRetry();

        assertThat(manualScheduler.enqueueCount).isEqualTo(0);
        assertThat(kvTablet.getFlushState()).isEqualTo(KvTablet.FlushState.IDLE);
    }

    private static void flushRocksDbL0Files(KvTablet tablet, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            byte[] key = ("l0-pressure-" + i).getBytes();
            tablet.getRocksDBKv().put(key, key);
            try (FlushOptions flushOptions = new FlushOptions()) {
                flushOptions.setWaitForFlush(true);
                tablet.getRocksDBKv().getDb().flush(flushOptions);
            }
        }
    }

    private static final class ManualKvFlushScheduler extends KvFlushScheduler {
        private int enqueueCount;
        private int retryCount;
        private final List<Long> retryDelaysMs = new ArrayList<>();

        private ManualKvFlushScheduler(Configuration conf) {
            super();
        }

        @Override
        public void enqueue(KvTablet tablet) {
            enqueueCount++;
        }

        @Override
        public void retryLater(KvTablet tablet) {
            retryLater(tablet, 100L);
        }

        @Override
        public void retryLater(KvTablet tablet, long delayMs) {
            retryCount++;
            retryDelaysMs.add(delayMs);
        }

        @Override
        public void close() {
            // No-op.
        }
    }

    @Test
    void testRocksDBMetrics() throws Exception {
        // Initialize tablet with schema
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());

        // Get RocksDB statistics
        RocksDBStatistics statistics = kvTablet.getRocksDBStatistics();
        assertThat(statistics).as("RocksDB statistics should be available").isNotNull();

        // Verify statistics is properly initialized
        io.github.fluss_contrib.rocksdb.Statistics stats = kvTablet.getRocksDBKv().getStatistics();
        assertThat(stats).as("RocksDB Statistics should be enabled").isNotNull();

        // All metrics should start at 0 for a fresh database
        assertThat(statistics.getBytesWritten()).isEqualTo(0);
        assertThat(statistics.getBytesRead()).isEqualTo(0);
        assertThat(statistics.getFlushBytesWritten()).isEqualTo(0);
        assertThat(statistics.getWriteLatencyMicros()).isEqualTo(0);
        assertThat(statistics.getGetLatencyMicros()).isEqualTo(0);
        assertThat(statistics.getNumFilesAtLevel0()).isEqualTo(0);
        assertThat(statistics.getFlushPending()).isEqualTo(0);
        assertThat(statistics.getCompactionPending()).isEqualTo(0);
        assertThat(statistics.getTotalMemoryUsage())
                .isGreaterThan(0); // Block cache is pre-allocated

        kvTablet.getRocksDBKv().put("key".getBytes(), "value".getBytes());
        assertThat(statistics.getMemTableUnFlushedMemoryUsage()).isPositive();
        assertThat(statistics.getTotalMemoryUsage())
                .isEqualTo(
                        statistics.getMemTableMemoryUsage()
                                + statistics.getTableReadersMemoryUsage()
                                + statistics.getBlockCacheMemoryUsage());

        // ========== Phase 1: Write and Flush ==========
        int numRecords = 10000;
        List<KvRecord> rows = new ArrayList<>();
        for (int i = 0; i < numRecords; i++) {
            rows.add(
                    kvRecordFactory.ofRecord(
                            String.valueOf(i).getBytes(), new Object[] {i, "value-" + i}));
        }
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(rows), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        // After write and flush: must have written data to RocksDB
        long bytesWrittenAfterFlush = statistics.getBytesWritten();
        assertThat(bytesWrittenAfterFlush)
                .as("Must write data to RocksDB after flush")
                .isGreaterThan(0);

        // Flush must have written bytes (memtable to SST file)
        long flushBytesWritten = statistics.getFlushBytesWritten();
        // Note: FLUSH_WRITE_BYTES may not be tracked in all configurations
        assertThat(flushBytesWritten)
                .as("Flush bytes written is non-negative")
                .isGreaterThanOrEqualTo(0);

        // Write latency must be tracked for write operations
        long writeLatency = statistics.getWriteLatencyMicros();
        assertThat(writeLatency)
                .as("Write latency must be > 0 after write operations")
                .isGreaterThan(0);

        // After flush, there should be at least 1 L0 file (unless immediate compaction occurred)
        long numL0Files = statistics.getNumFilesAtLevel0();
        assertThat(numL0Files)
                .as("Should have L0 files after flush (or 0 if compacted)")
                .isGreaterThanOrEqualTo(0);

        // Flush pending must be 0 after flush completes
        assertThat(statistics.getFlushPending())
                .as("No pending flush after completion")
                .isEqualTo(0);

        // ========== Phase 2: Read Operations ==========
        List<byte[]> keysToRead = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            keysToRead.add(String.valueOf(i).getBytes());
        }
        List<ByteArraySlice> readValues = kvTablet.multiGet(keysToRead);
        assertThat(readValues).hasSize(100);
        assertThat(kvTablet.getRocksDBKv().get("key".getBytes())).isEqualTo("value".getBytes());

        // After point reads: get latency must be tracked
        long getLatency = statistics.getGetLatencyMicros();
        assertThat(getLatency)
                .as("Get latency must be tracked after read operations")
                .isGreaterThan(0);

        // Bytes read may increase (depending on cache hits)
        long bytesRead = statistics.getBytesRead();
        // Note: bytesRead could be 0 if all data was served from block cache
        assertThat(bytesRead).as("Bytes read is non-negative").isGreaterThanOrEqualTo(0);

        // ========== Phase 3: Write More Data to Trigger Compaction ==========
        List<KvRecord> moreRows = new ArrayList<>();
        for (int i = numRecords; i < numRecords * 2; i++) {
            moreRows.add(
                    kvRecordFactory.ofRecord(
                            String.valueOf(i).getBytes(), new Object[] {i, "value-" + i}));
        }
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(moreRows), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        // Bytes written must increase with more data
        long bytesWrittenAfterSecondFlush = statistics.getBytesWritten();
        assertThat(bytesWrittenAfterSecondFlush)
                .as("Bytes written must increase with second batch")
                .isGreaterThan(bytesWrittenAfterFlush);

        // ========== Phase 4: Manual Compaction ==========
        long compactionBytesReadBefore = statistics.getCompactionBytesRead();
        long compactionBytesWrittenBefore = statistics.getCompactionBytesWritten();
        long compactionTimeBefore = statistics.getCompactionTimeMicros();

        // Trigger manual compaction
        try {
            kvTablet.getRocksDBKv().getDb().compactRange();
        } catch (Exception e) {
            // Compaction failure is acceptable in test
        }

        // After compaction: verify compaction metrics increased
        long compactionBytesReadAfter = statistics.getCompactionBytesRead();
        long compactionBytesWrittenAfter = statistics.getCompactionBytesWritten();
        long compactionTimeAfter = statistics.getCompactionTimeMicros();

        // If any compaction occurred, all three metrics should increase
        boolean compactionOccurred =
                compactionBytesReadAfter > compactionBytesReadBefore
                        || compactionBytesWrittenAfter > compactionBytesWrittenBefore
                        || compactionTimeAfter > compactionTimeBefore;

        if (compactionOccurred) {
            assertThat(compactionBytesReadAfter)
                    .as("Compaction must read data")
                    .isGreaterThan(compactionBytesReadBefore);
            assertThat(compactionBytesWrittenAfter)
                    .as("Compaction must write data")
                    .isGreaterThan(compactionBytesWrittenBefore);
            assertThat(compactionTimeAfter)
                    .as("Compaction must take time")
                    .isGreaterThan(compactionTimeBefore);
        }

        // Compaction pending must be 0 after compaction completes
        assertThat(statistics.getCompactionPending())
                .as("No pending compaction after completion")
                .isEqualTo(0);

        // ========== Phase 5: Verify Final State Before Close ==========
        // Bytes written must be positive after all operations
        assertThat(statistics.getBytesWritten())
                .as("Total bytes written must be positive")
                .isGreaterThan(0);

        // Write and get latency must be positive (operations occurred)
        assertThat(statistics.getWriteLatencyMicros())
                .as("Write latency must be positive after writes")
                .isGreaterThan(0);
        assertThat(statistics.getGetLatencyMicros())
                .as("Get latency must be positive after reads")
                .isGreaterThan(0);

        // No pending operations
        assertThat(statistics.getFlushPending()).isEqualTo(0);
        assertThat(statistics.getCompactionPending()).isEqualTo(0);

        // Memory usage should be reasonable (> 0 due to block cache + memtables)
        assertThat(statistics.getTotalMemoryUsage())
                .as("Total memory usage must be positive")
                .isGreaterThan(0);

        // ========== Phase 5.1: Verify Fine-Grained Memory Metrics ==========
        // All fine-grained memory metrics should be non-negative
        long memTableUsage = statistics.getMemTableMemoryUsage();
        assertThat(memTableUsage)
                .as("MemTable memory usage should be non-negative")
                .isGreaterThanOrEqualTo(0);

        long memTableUnFlushedUsage = statistics.getMemTableUnFlushedMemoryUsage();
        assertThat(memTableUnFlushedUsage)
                .as("Unflushed memtable memory usage should be non-negative")
                .isGreaterThanOrEqualTo(0);

        long tableReadersUsage = statistics.getTableReadersMemoryUsage();
        assertThat(tableReadersUsage)
                .as("Table readers memory usage should be non-negative")
                .isGreaterThanOrEqualTo(0);

        long blockCacheMemoryUsage = statistics.getBlockCacheMemoryUsage();
        assertThat(blockCacheMemoryUsage)
                .as("Block cache memory usage should be non-negative")
                .isGreaterThanOrEqualTo(0);

        long blockCachePinnedUsage = statistics.getBlockCachePinnedUsage();
        assertThat(blockCachePinnedUsage)
                .as("Block cache pinned usage should be non-negative")
                .isGreaterThanOrEqualTo(0);

        // Total memory usage should be at least as large as any individual component
        long totalMemoryUsage = statistics.getTotalMemoryUsage();
        assertThat(totalMemoryUsage)
                .as("Total memory should be at least as large as memtable usage")
                .isGreaterThanOrEqualTo(memTableUsage);
        assertThat(totalMemoryUsage)
                .as("Total memory should be at least as large as table readers usage")
                .isGreaterThanOrEqualTo(tableReadersUsage);
        assertThat(totalMemoryUsage)
                .as("Total memory should be at least as large as block cache usage")
                .isGreaterThanOrEqualTo(blockCacheMemoryUsage);

        // ========== Phase 6: Verify Metrics After Close ==========
        kvTablet.close();

        // After close: all metrics must return 0 (ResourceGuard protection)
        assertThat(statistics.getBytesWritten()).isEqualTo(0);
        assertThat(statistics.getBytesRead()).isEqualTo(0);
        assertThat(statistics.getFlushBytesWritten()).isEqualTo(0);
        assertThat(statistics.getWriteLatencyMicros()).isEqualTo(0);
        assertThat(statistics.getGetLatencyMicros()).isEqualTo(0);
        assertThat(statistics.getNumFilesAtLevel0()).isEqualTo(0);
        assertThat(statistics.getFlushPending()).isEqualTo(0);
        assertThat(statistics.getCompactionPending()).isEqualTo(0);
        assertThat(statistics.getCompactionBytesRead()).isEqualTo(0);
        assertThat(statistics.getCompactionBytesWritten()).isEqualTo(0);
        assertThat(statistics.getCompactionTimeMicros()).isEqualTo(0);
        assertThat(statistics.getTotalMemoryUsage()).isEqualTo(0);

        // Fine-grained memory metrics should also return 0 after close
        assertThat(statistics.getMemTableMemoryUsage()).isEqualTo(0);
        assertThat(statistics.getMemTableUnFlushedMemoryUsage()).isEqualTo(0);
        assertThat(statistics.getTableReadersMemoryUsage()).isEqualTo(0);
        assertThat(statistics.getBlockCacheMemoryUsage()).isEqualTo(0);
        assertThat(statistics.getBlockCachePinnedUsage()).isEqualTo(0);
    }

    // ==================== Row Count Tests ====================

    @Test
    void testRowCountBasic() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());

        // Initially row count should be 0
        assertThat(kvTablet.getRowCount()).isEqualTo(0);

        // Insert 5 records
        for (int i = 1; i <= 5; i++) {
            KvRecordBatch batch =
                    kvRecordBatchFactory.ofRecords(
                            kvRecordFactory.ofRecord("key" + i, new Object[] {i, "val" + i}));
            kvTablet.putAsLeader(batch, null);
        }
        flushAndWait(kvTablet, Long.MAX_VALUE);

        // Row count should be 5
        assertThat(kvTablet.getRowCount()).isEqualTo(5);

        // Delete 2 records
        for (int i = 1; i <= 2; i++) {
            KvRecordBatch deleteBatch =
                    kvRecordBatchFactory.ofRecords(kvRecordFactory.ofRecord("key" + i, null));
            kvTablet.putAsLeader(deleteBatch, null);
        }
        flushAndWait(kvTablet, Long.MAX_VALUE);

        // Row count should be 3
        assertThat(kvTablet.getRowCount()).isEqualTo(3);

        kvTablet.close();
    }

    private byte[] readRawValue(String key) throws Exception {
        return kvTablet.getRocksDBKv().multiGet(Collections.singletonList(key.getBytes())).get(0);
    }

    private static void assertValueBodySlice(ByteArraySlice slice, byte[] expectedValue) {
        assertThat(slice.offset()).isEqualTo(Long.BYTES);
        assertThat(slice.length()).isEqualTo(slice.array().length - Long.BYTES);
        assertThat(slice.toByteArray()).containsExactly(expectedValue);
    }

    private BinaryValue decodeTaggedValue(byte[] value) {
        return new ValueDecoder(schemaGetter, KvFormat.COMPACTED, KvValueLayout.TAGGED)
                .decodeValue(value);
    }

    private static long readTaggedValueTag(byte[] value) {
        return KvValueLayout.TAGGED.readValueTag(MemorySegment.wrap(value));
    }

    private static Schema eventTimeSchema() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("event_time", DataTypes.BIGINT())
                .column("name", DataTypes.STRING())
                .primaryKey("id")
                .build();
    }

    private static Map<String, String> kvTtlEventTimeConfig() {
        Map<String, String> tableConfig = new HashMap<>();
        tableConfig.put(ConfigOptions.TABLE_KV_TTL.key(), "1 h");
        tableConfig.put(
                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                String.valueOf(KvValueLayout.TAGGED.version()));
        tableConfig.put(ConfigOptions.TABLE_KV_TTL_TIME_COLUMN.key(), "event_time");
        return tableConfig;
    }

    private static Map<String, String> kvTtlProcessTimeConfig() {
        Map<String, String> tableConfig = new HashMap<>();
        tableConfig.put(ConfigOptions.TABLE_KV_TTL.key(), "1 h");
        tableConfig.put(
                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                String.valueOf(KvValueLayout.TAGGED.version()));
        return tableConfig;
    }

    @Test
    void testRowCountWithUpsert() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());

        // Initially row count should be 0
        assertThat(kvTablet.getRowCount()).isEqualTo(0);

        // Insert a record
        KvRecordBatch batch1 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("key1", new Object[] {1, "val1"}));
        kvTablet.putAsLeader(batch1, null);
        flushAndWait(kvTablet, Long.MAX_VALUE);
        assertThat(kvTablet.getRowCount()).isEqualTo(1);

        // Update the same record (upsert) - row count should not change
        KvRecordBatch batch2 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("key1", new Object[] {1, "val1_updated"}));
        kvTablet.putAsLeader(batch2, null);
        flushAndWait(kvTablet, Long.MAX_VALUE);
        assertThat(kvTablet.getRowCount()).isEqualTo(1);

        // Insert another record
        KvRecordBatch batch3 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("key2", new Object[] {2, "val2"}));
        kvTablet.putAsLeader(batch3, null);
        flushAndWait(kvTablet, Long.MAX_VALUE);
        assertThat(kvTablet.getRowCount()).isEqualTo(2);

        kvTablet.close();
    }

    @Test
    void testRowCountDisabledForWalChangelog() throws Exception {
        // Create KvTablet with WAL changelog mode
        Map<String, String> tableConfig = new HashMap<>();
        tableConfig.put(ConfigOptions.TABLE_CHANGELOG_IMAGE.key(), "WAL");
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, tableConfig);

        // Insert some records
        KvRecordBatch batch =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("key1", new Object[] {1, "val1"}));
        kvTablet.putAsLeader(batch, null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        // Getting row count should throw exception for WAL changelog mode
        assertThatThrownBy(() -> kvTablet.getRowCount())
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Row count is disabled for this table");

        kvTablet.close();
    }

    @Test
    void testRowCountDisabledForKvTTL() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, kvTtlProcessTimeConfig());

        KvRecordBatch batch =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("key1", new Object[] {1, "val1"}));
        kvTablet.putAsLeader(batch, null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        assertThatThrownBy(() -> kvTablet.getRowCount())
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("row TTL");
        assertThat(kvTablet.getTabletState().getRowCount()).isNull();

        kvTablet.close();
    }

    @Test
    void testRowCountWithMixedOperations() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());

        // Initially row count should be 0
        assertThat(kvTablet.getRowCount()).isEqualTo(0);

        // Batch of mixed operations: insert 10 records
        List<KvRecord> records = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            records.add(kvRecordFactory.ofRecord("key" + i, new Object[] {i, "val" + i}));
        }
        KvRecordBatch insertBatch = kvRecordBatchFactory.ofRecords(records);
        kvTablet.putAsLeader(insertBatch, null);
        flushAndWait(kvTablet, Long.MAX_VALUE);
        assertThat(kvTablet.getRowCount()).isEqualTo(10);

        // Delete some, insert new ones, update existing ones in sequence
        // Delete keys 1-3
        List<KvRecord> deleteRecords = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            deleteRecords.add(kvRecordFactory.ofRecord("key" + i, null));
        }
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(deleteRecords), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);
        assertThat(kvTablet.getRowCount()).isEqualTo(7);

        // Insert new keys 11-15
        List<KvRecord> newRecords = new ArrayList<>();
        for (int i = 11; i <= 15; i++) {
            newRecords.add(kvRecordFactory.ofRecord("key" + i, new Object[] {i, "val" + i}));
        }
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(newRecords), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);
        assertThat(kvTablet.getRowCount()).isEqualTo(12);

        // Update existing key 4 - row count should not change
        KvRecordBatch updateBatch =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("key4", new Object[] {4, "val4_updated"}));
        kvTablet.putAsLeader(updateBatch, null);
        flushAndWait(kvTablet, Long.MAX_VALUE);
        assertThat(kvTablet.getRowCount()).isEqualTo(12);

        kvTablet.close();
    }

    @Test
    void testFlushDoesNotRegressFlushedLogOffset() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());

        List<KvRecord> inserts = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            inserts.add(kvRecordFactory.ofRecord("key" + i, new Object[] {i, "val" + i}));
        }
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(inserts), null);

        List<KvRecord> deletes = new ArrayList<>();
        for (int i = 1; i <= 2; i++) {
            deletes.add(kvRecordFactory.ofRecord("key" + i, null));
        }
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(deletes), null);

        long highOffset = logTablet.localLogEndOffset();
        flushAndWait(kvTablet, highOffset);
        TabletState stateAfterHighFlush = kvTablet.getTabletState();
        assertThat(stateAfterHighFlush.getFlushedLogOffset()).isEqualTo(highOffset);
        assertThat(stateAfterHighFlush.getRowCount()).isEqualTo(3L);
        assertThat(kvTablet.getRowCount()).isEqualTo(3);

        long lowOffset = highOffset - 2;
        flushAndWait(kvTablet, lowOffset);
        TabletState stateAfterLowFlush = kvTablet.getTabletState();

        assertThat(stateAfterLowFlush.getFlushedLogOffset()).isEqualTo(highOffset);
        assertThat(stateAfterLowFlush.getRowCount()).isEqualTo(3L);
        assertThat(kvTablet.getRowCount()).isEqualTo(3);

        kvTablet.close();
    }

    @Test
    void testOpenScan_emptyBucket_returnsNullContext() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());
        OpenScanResult result = kvTablet.openScan("scanner-empty", -1L, 0L);
        assertThat(result).isNotNull();
        assertThat(result.getContext()).isNull();
        assertThat(result.getLogOffset()).isGreaterThanOrEqualTo(0L);
    }

    @Test
    void testOpenScan_returnsAllRows() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());

        int numRows = 5;
        List<KvRecord> rows = new ArrayList<>();
        for (int i = 0; i < numRows; i++) {
            rows.add(
                    kvRecordFactory.ofRecord(
                            String.valueOf(i).getBytes(), new Object[] {i, "v" + i}));
        }
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(rows), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        OpenScanResult result = kvTablet.openScan("scanner-all", -1L, 0L);
        ScannerContext context = result.getContext();
        assertThat(context).isNotNull();
        assertThat(result.getLogOffset()).isEqualTo(context.getLogOffset());

        int count = 0;
        while (context.isValid()) {
            assertThat(context.currentValue()).isNotNull();
            context.advance();
            count++;
        }
        context.close();

        assertThat(count).isEqualTo(numRows);
    }

    /** Snapshot isolation: rows written after openScan must not appear in the scan. */
    @Test
    void testOpenScan_snapshotIsolation() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());

        List<KvRecord> initialRows =
                Arrays.asList(
                        kvRecordFactory.ofRecord("0".getBytes(), new Object[] {0, "v0"}),
                        kvRecordFactory.ofRecord("1".getBytes(), new Object[] {1, "v1"}),
                        kvRecordFactory.ofRecord("2".getBytes(), new Object[] {2, "v2"}));
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(initialRows), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        ScannerContext context = kvTablet.openScan("scanner-snap", -1L, 0L).getContext();
        assertThat(context).isNotNull();

        List<KvRecord> lateRows =
                Arrays.asList(
                        kvRecordFactory.ofRecord("3".getBytes(), new Object[] {3, "v3"}),
                        kvRecordFactory.ofRecord("4".getBytes(), new Object[] {4, "v4"}));
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(lateRows), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        int count = 0;
        while (context.isValid()) {
            context.advance();
            count++;
        }
        context.close();

        assertThat(count).isEqualTo(3);
    }

    @Test
    void testOpenScan_withLimit() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());

        int numRows = 5;
        List<KvRecord> rows = new ArrayList<>();
        for (int i = 0; i < numRows; i++) {
            rows.add(
                    kvRecordFactory.ofRecord(
                            String.valueOf(i).getBytes(), new Object[] {i, "v" + i}));
        }
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(rows), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        long limit = 3L;
        ScannerContext context = kvTablet.openScan("scanner-limit", limit, 0L).getContext();
        assertThat(context).isNotNull();

        int count = 0;
        while (context.isValid()) {
            context.advance();
            count++;
        }
        context.close();

        assertThat(count).isEqualTo((int) limit);
    }

    @Test
    void testOpenScan_multipleSessionsIndependent() throws Exception {
        initLogTabletAndKvTablet(DATA1_SCHEMA_PK, new HashMap<>());

        List<KvRecord> rows =
                Arrays.asList(
                        kvRecordFactory.ofRecord("0".getBytes(), new Object[] {0, "v0"}),
                        kvRecordFactory.ofRecord("1".getBytes(), new Object[] {1, "v1"}),
                        kvRecordFactory.ofRecord("2".getBytes(), new Object[] {2, "v2"}));
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(rows), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);

        ScannerContext ctx1 = kvTablet.openScan("scanner-a", -1L, 0L).getContext();
        ScannerContext ctx2 = kvTablet.openScan("scanner-b", -1L, 0L).getContext();
        assertThat(ctx1).isNotNull();
        assertThat(ctx2).isNotNull();

        int count1 = 0;
        while (ctx1.isValid()) {
            ctx1.advance();
            count1++;
        }
        ctx1.close();

        int count2 = 0;
        while (ctx2.isValid()) {
            ctx2.advance();
            count2++;
        }
        ctx2.close();

        assertThat(count1).isEqualTo(3);
        assertThat(count2).isEqualTo(3);
    }
}
