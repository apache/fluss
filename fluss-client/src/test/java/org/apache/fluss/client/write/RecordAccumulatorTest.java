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

package org.apache.fluss.client.write;

import org.apache.fluss.client.metrics.TestingWriterMetricGroup;
import org.apache.fluss.cluster.BucketLocation;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.DefaultKvRecord;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.IndexedLogRecord;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordReadContext;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.MutationType;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.arrow.ArrowWriter;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.row.indexed.IndexedRow;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.shaded.netty4.io.netty.buffer.UnpooledByteBufAllocator;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.ManualClock;

import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.indexedRow;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.utils.BytesUtils.toArray;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link RecordAccumulator}. */
@Isolated("Observes Netty's process-wide direct-memory metric.")
class RecordAccumulatorTest {
    private static final long ZSTD_TABLE_ID = 16001L;
    private static final PhysicalTablePath ZSTD_PHYSICAL_TABLE_PATH =
            PhysicalTablePath.of(TablePath.of("test_db_1", "test_zstd_table_1"));
    private static final TableInfo ZSTD_TABLE_INFO =
            TableInfo.of(
                    ZSTD_PHYSICAL_TABLE_PATH.getTablePath(),
                    ZSTD_TABLE_ID,
                    1,
                    TableDescriptor.builder()
                            .schema(DATA1_SCHEMA)
                            .distributedBy(10)
                            .property(ConfigOptions.TABLE_LOG_ARROW_COMPRESSION_TYPE.key(), "zstd")
                            .build(),
                    DEFAULT_REMOTE_DATA_DIR,
                    System.currentTimeMillis(),
                    System.currentTimeMillis());

    private final int numBuckets = DATA1_TABLE_INFO.getNumBuckets();

    ServerNode node1 = new ServerNode(1, "localhost", 90, ServerType.TABLET_SERVER, "rack1");
    ServerNode node2 = new ServerNode(2, "localhost", 91, ServerType.TABLET_SERVER, "rack2");
    ServerNode node3 = new ServerNode(3, "localhost", 92, ServerType.TABLET_SERVER, "rack3");
    private final int[] serverNodes = new int[] {node1.id(), node2.id(), node3.id()};
    private final TableBucket tb1 = new TableBucket(DATA1_TABLE_ID, 0);
    private final TableBucket tb2 = new TableBucket(DATA1_TABLE_ID, 1);
    private final TableBucket tb3 = new TableBucket(DATA1_TABLE_ID, 2);
    private final TableBucket tb4 = new TableBucket(DATA1_TABLE_ID, 3);
    private final BucketLocation bucket1 =
            new BucketLocation(
                    DATA1_PHYSICAL_TABLE_PATH, DATA1_TABLE_ID, 0, node1.id(), serverNodes);
    private final BucketLocation bucket2 =
            new BucketLocation(
                    DATA1_PHYSICAL_TABLE_PATH, DATA1_TABLE_ID, 1, node1.id(), serverNodes);
    private final BucketLocation bucket3 =
            new BucketLocation(
                    DATA1_PHYSICAL_TABLE_PATH, DATA1_TABLE_ID, 2, node2.id(), serverNodes);
    private final BucketLocation bucket4 =
            new BucketLocation(
                    DATA1_PHYSICAL_TABLE_PATH, DATA1_TABLE_ID, 3, node2.id(), serverNodes);

    private final WriteCallback writeCallback =
            (bucket, offset, exception) -> {
                if (exception != null) {
                    throw new RuntimeException(exception);
                }
            };
    private final ManualClock clock = new ManualClock(System.currentTimeMillis());
    private final TestingBucketAssigner bucketAssigner = new TestingBucketAssigner();
    private Configuration conf;
    private Cluster cluster;
    private SchemaGetter schemaGetter;

    @BeforeEach
    public void start() {
        conf = new Configuration();
        // init cluster.
        cluster = updateCluster(Arrays.asList(bucket1, bucket2, bucket3));
        schemaGetter = new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA, (short) 1));
    }

    // TODO Add more tests to test lingMs, retryBackoffMs, deliveryTimeoutMs and
    //  nextBatchExpiryTimeMs if we introduced.

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAccumulatorMemoryMetrics(boolean useDirectMemory) throws Exception {
        if (useDirectMemory) {
            conf.set(ConfigOptions.CLIENT_ARROW_USE_DIRECT_MEMORY, true);
        }
        int batchSize = 1024;
        TestingWriterMetricGroup metrics = TestingWriterMetricGroup.newInstance();
        RecordAccumulator accum =
                createTestRecordAccumulator(
                        5000, batchSize, 256, 10L * batchSize, bucketAssigner, metrics);

        long nettyMemoryBefore = UnpooledByteBufAllocator.DEFAULT.metric().usedDirectMemory();
        try {
            assertThat(metrics.getMetrics())
                    .containsKeys(
                            MetricNames.WRITER_ACCUMULATOR_HEAP_MEMORY_USED_BYTES,
                            MetricNames.WRITER_ACCUMULATOR_ARROW_MEMORY_USED_BYTES,
                            MetricNames.WRITER_ACCUMULATOR_DIRECT_MEMORY_ALLOCATED_BYTES);

            Gauge<?> heapMemoryUsed =
                    (Gauge<?>)
                            metrics.getMetrics()
                                    .get(MetricNames.WRITER_ACCUMULATOR_HEAP_MEMORY_USED_BYTES);
            Gauge<?> arrowMemoryUsed =
                    (Gauge<?>)
                            metrics.getMetrics()
                                    .get(MetricNames.WRITER_ACCUMULATOR_ARROW_MEMORY_USED_BYTES);
            Gauge<?> directMemoryAllocatedBytes =
                    (Gauge<?>)
                            metrics.getMetrics()
                                    .get(
                                            MetricNames
                                                    .WRITER_ACCUMULATOR_DIRECT_MEMORY_ALLOCATED_BYTES);

            assertThat(((Number) heapMemoryUsed.getValue()).longValue()).isZero();
            assertThat(((Number) arrowMemoryUsed.getValue()).longValue()).isZero();
            assertThat(((Number) directMemoryAllocatedBytes.getValue()).longValue()).isZero();

            bucketAssigner.setBucketId(0);
            accum.append(
                    WriteRecord.forArrowAppend(
                            DATA1_TABLE_INFO, DATA1_PHYSICAL_TABLE_PATH, row(1, "a"), null),
                    (bucket, offset, exception) -> {},
                    cluster);

            long heapMemory = ((Number) heapMemoryUsed.getValue()).longValue();
            long arrowMemory = ((Number) arrowMemoryUsed.getValue()).longValue();
            long directMemory = ((Number) directMemoryAllocatedBytes.getValue()).longValue();
            assertThat(heapMemory).isPositive();
            assertThat(arrowMemory).isPositive();
            assertThat(directMemory).isGreaterThanOrEqualTo(arrowMemory);
            assertThat(
                            UnpooledByteBufAllocator.DEFAULT.metric().usedDirectMemory()
                                    - nettyMemoryBefore)
                    .isEqualTo(useDirectMemory ? directMemory : 0L);
        } finally {
            accum.close();
            accum.abortAllBatches(new RuntimeException("test cleanup"));
            accum.destroyResources();
        }
        assertThat(UnpooledByteBufAllocator.DEFAULT.metric().usedDirectMemory())
                .isEqualTo(nettyMemoryBefore);
    }

    @Test
    void testDrainBatches() throws Exception {
        // test case: node1(tb1, tb2), node2(tb3).
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        long batchSize = getTestBatchSize(row);
        RecordAccumulator accum = createTestRecordAccumulator((int) batchSize, Integer.MAX_VALUE);

        // add bucket into cluster.
        cluster = updateCluster(Arrays.asList(bucket1, bucket2, bucket3, bucket4));

        TableInfo tableInfo = withBucketCount(4);

        // initial data.
        for (int i = 0; i < 4; i++) {
            bucketAssigner.setBucketId(i);
            accum.append(createRecord(row, tableInfo), writeCallback, cluster);
        }

        // drain batches from 2 nodes: node1 => tb1, node2 => tb3, because the max request size is
        // full after the first batch drained
        Map<Integer, List<ReadyWriteBatch>> batches1 =
                accum.drain(
                        cluster,
                        new HashSet<>(Arrays.asList(node1.id(), node2.id())),
                        (int) batchSize);
        verifyTableBucketInBatches(batches1, tb1, tb3);

        // add record for tb1, tb3
        bucketAssigner.setBucketId(0);
        accum.append(createRecord(row, tableInfo), writeCallback, cluster);
        bucketAssigner.setBucketId(2);
        accum.append(createRecord(row, tableInfo), writeCallback, cluster);

        // drain batches from 2 nodes: node1 => tb2, node2 => tb4, because the max request size is
        // full after the first batch drained. The drain index should start from next table bucket,
        // that is, node1 => tb2, node2 => tb4
        Map<Integer, List<ReadyWriteBatch>> batches2 =
                accum.drain(
                        cluster,
                        new HashSet<>(Arrays.asList(node1.id(), node2.id())),
                        (int) batchSize);
        verifyTableBucketInBatches(batches2, tb2, tb4);

        // make sure in next run, the drain index will start from the beginning.
        Map<Integer, List<ReadyWriteBatch>> batches3 =
                accum.drain(
                        cluster,
                        new HashSet<>(Arrays.asList(node1.id(), node2.id())),
                        (int) batchSize);
        verifyTableBucketInBatches(batches3, tb1, tb3);
    }

    @Test
    void testDrainCompressedBatches() throws Exception {
        int batchSize = 10 * 1024;
        int bucketNum = ZSTD_TABLE_INFO.getNumBuckets();
        RecordAccumulator accum =
                createTestRecordAccumulator(
                        Integer.MAX_VALUE, batchSize, batchSize, Integer.MAX_VALUE);
        List<BucketLocation> bucketLocations = new ArrayList<>();
        for (int b = 0; b < bucketNum; b++) {
            bucketLocations.add(
                    new BucketLocation(
                            ZSTD_PHYSICAL_TABLE_PATH, ZSTD_TABLE_ID, b, node1.id(), serverNodes));
        }
        // all buckets are located in node1
        cluster = updateCluster(bucketLocations);

        appendUntilCompressionRatioStable(accum, batchSize);

        for (int i = 0; i < bucketNum; i++) {
            appendUntilBatchFull(accum, i);
        }

        // All buckets are located in node1.
        Map<Integer, List<ReadyWriteBatch>> batches =
                accum.drain(cluster, Collections.singleton(node1.id()), batchSize * bucketNum);
        // the compression ratio is smaller than 1.0,
        // so bucketNum * batch_size should contain all compressed batches for each bucket
        assertThat(batches.containsKey(node1.id())).isTrue();
        int batchCount = batches.get(node1.id()).size();
        assertThat(batchCount).isBetween(bucketNum - 1, bucketNum);

        double averageBatchSize =
                batches.get(node1.id()).stream()
                                .mapToInt(b -> b.writeBatch().build().getBytesLength())
                                .sum()
                        / (batchCount * 1.0);
        assertThat(averageBatchSize).isBetween(batchSize * 0.8, batchSize * 1.1);
    }

    private void appendUntilCompressionRatioStable(RecordAccumulator accum, int batchSize)
            throws Exception {
        while (true) {
            appendUntilBatchFull(accum, 0);
            Map<Integer, List<ReadyWriteBatch>> batches =
                    accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE);
            WriteBatch batch = batches.get(node1.id()).get(0).writeBatch();
            int actualSize = batch.build().getBytesLength();
            if (actualSize > batchSize * ArrowWriter.BUFFER_USAGE_RATIO) {
                return;
            }
        }
    }

    private void appendUntilBatchFull(RecordAccumulator accum, int bucketId) throws Exception {
        while (true) {
            GenericRow row = row(1, RandomStringUtils.random(10));
            PhysicalTablePath tablePath = PhysicalTablePath.of(ZSTD_TABLE_INFO.getTablePath());
            WriteRecord record = WriteRecord.forArrowAppend(ZSTD_TABLE_INFO, tablePath, row, null);
            // append until the batch is full
            bucketAssigner.setBucketId(bucketId);
            if (accum.append(record, writeCallback, cluster).batchIsFull) {
                break;
            }
        }
    }

    @Test
    void testFull() throws Exception {
        // test case assumes that the records do not fill the batch completely
        int batchSize = 1024;
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});

        RecordAccumulator accum = createTestRecordAccumulator(batchSize, 10L * batchSize);
        int appends = expectedNumAppends(row, batchSize);
        for (int i = 0; i < appends; i++) {
            // append to the first batch
            bucketAssigner.setBucketId(0);
            accum.append(createRecord(row), writeCallback, cluster);
            Deque<WriteBatch> writeBatches =
                    accum.getReadyDeque(DATA1_PHYSICAL_TABLE_PATH, tb1.getBucket());
            assertThat(writeBatches).hasSize(1);

            WriteBatch batch = writeBatches.peekFirst();
            assertThat(batch.isClosed()).isFalse();
            // No buckets should be ready.
            assertThat(accum.ready(cluster).readyNodes.size()).isEqualTo(0);
        }

        // this appends doesn't fit in the first batch, so a new batch is created and the first
        // batch is closed.
        bucketAssigner.setBucketId(0);
        accum.append(createRecord(row), writeCallback, cluster);
        Deque<WriteBatch> writeBatches =
                accum.getReadyDeque(DATA1_PHYSICAL_TABLE_PATH, tb1.getBucket());
        assertThat(writeBatches).hasSize(2);
        Iterator<WriteBatch> bucketBatchesIterator = writeBatches.iterator();
        assertThat(bucketBatchesIterator.next().isClosed()).isTrue();
        // Bucket's leader should be ready.
        assertThat(accum.ready(cluster).readyNodes).isEqualTo(Collections.singleton(node1.id()));

        List<ReadyWriteBatch> batches =
                accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE)
                        .get(node1.id());
        assertThat(batches.size()).isEqualTo(1);
        WriteBatch batch = batches.get(0).writeBatch();
        assertThat(batch).isInstanceOf(IndexedLogWriteBatch.class);
        MemoryLogRecords memoryLogRecords = MemoryLogRecords.pointToBytesView(batch.build());
        Iterator<LogRecordBatch> iterator = memoryLogRecords.batches().iterator();
        try (LogRecordReadContext readContext =
                        LogRecordReadContext.createIndexedReadContext(
                                DATA1_ROW_TYPE, DATA1_TABLE_INFO.getSchemaId(), schemaGetter);
                CloseableIterator<LogRecord> iter = iterator.next().records(readContext)) {
            for (int i = 0; i < appends; i++) {
                LogRecord record = iter.next();
                assertThat(record.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                assertThat(record.getRow()).isEqualTo(row);
            }
            assertThat(iter.hasNext()).isFalse();
        }
    }

    @Test
    void testAppendKeepsResolvedBucketCount() throws Exception {
        int batchSize = 1024;
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        RecordAccumulator accum = createTestRecordAccumulator(batchSize, 10L * batchSize);

        accum.append(createRecord(row), writeCallback, cluster);
        // A newer table default must not override a context's resolved layout.
        accum.append(createRecord(row, withBucketCount(numBuckets + 1)), writeCallback, cluster);

        Deque<WriteBatch> writeBatches =
                accum.getReadyDeque(DATA1_PHYSICAL_TABLE_PATH, tb1.getBucket());
        assertThat(writeBatches).hasSize(1);
        WriteBatch batch = writeBatches.getFirst();
        assertThat(batch.isClosed()).isFalse();
        assertThat(batch.getBucketCount()).isEqualTo(numBuckets);
        assertThat(batch.getRecordCount()).isEqualTo(2);
    }

    @Test
    void testAppendRollsNewBatchWhenSchemaIdChanges() throws Exception {
        int batchSize = 1024;
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        RecordAccumulator accum = createTestRecordAccumulator(batchSize, 10L * batchSize);
        int oldSchemaId = DATA1_TABLE_INFO.getSchemaId();
        int newSchemaId = oldSchemaId + 1;

        bucketAssigner.setBucketId(0);
        accum.append(createRecord(row), writeCallback, cluster);
        // a record with a bumped schema id closes the old-schema batch and rolls a new one.
        bucketAssigner.setBucketId(0);
        accum.append(createRecord(row, withSchemaId(newSchemaId)), writeCallback, cluster);

        Deque<WriteBatch> writeBatches =
                accum.getReadyDeque(DATA1_PHYSICAL_TABLE_PATH, tb1.getBucket());
        assertThat(writeBatches).hasSize(2);
        Iterator<WriteBatch> batchIterator = writeBatches.iterator();
        WriteBatch oldBatch = batchIterator.next();
        assertThat(oldBatch.isClosed()).isTrue();
        assertThat(oldBatch.schemaId()).isEqualTo(oldSchemaId);
        assertThat(oldBatch.getRecordCount()).isEqualTo(1);
        WriteBatch newBatch = batchIterator.next();
        assertThat(newBatch.isClosed()).isFalse();
        assertThat(newBatch.schemaId()).isEqualTo(newSchemaId);
        assertThat(newBatch.getRecordCount()).isEqualTo(1);
    }

    @Test
    void testAppendLarge() throws Exception {
        int batchSize = 100;
        // set batch timeout as 0 to make sure batch are always ready.
        RecordAccumulator accum = createTestRecordAccumulator(0, batchSize, batchSize, 10L * 1024);

        // a row with size > 2 * batchSize
        IndexedRow row1 =
                indexedRow(DATA1_ROW_TYPE, new Object[] {100000000, new String(new char[2 * 100])});
        // row size > 10;
        bucketAssigner.setBucketId(0);
        accum.append(createRecord(row1), writeCallback, cluster);
        // bucket's leader should be ready for bucket0.
        assertThat(accum.ready(cluster).readyNodes).isEqualTo(Collections.singleton(node1.id()));

        Deque<WriteBatch> writeBatches =
                accum.getReadyDeque(DATA1_PHYSICAL_TABLE_PATH, tb1.getBucket());
        assertThat(writeBatches).hasSize(1);
        WriteBatch batch = writeBatches.peek();
        assertThat(batch).isInstanceOf(IndexedLogWriteBatch.class);
        assertThat(batch).isNotNull();
        MemoryLogRecords memoryLogRecords = MemoryLogRecords.pointToBytesView(batch.build());
        Iterator<? extends LogRecordBatch> iterator = memoryLogRecords.batches().iterator();
        assertThat(iterator.hasNext()).isTrue();
        LogRecordBatch logRecordBatch = iterator.next();
        try (LogRecordReadContext readContext =
                LogRecordReadContext.createIndexedReadContext(
                        DATA1_ROW_TYPE, DATA1_TABLE_INFO.getSchemaId(), schemaGetter)) {
            LogRecord record = logRecordBatch.records(readContext).next();
            assertThat(record.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
            assertThat(record.logOffset()).isEqualTo(0L);
            assertThat(record.getRow()).isEqualTo(row1);
        }
    }

    @Test
    void testAppendWithStickyBucketAssigner() throws Exception {
        // The next record after expectedAppends must overflow the current batch.
        int batchSize = 100;
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        StickyBucketAssigner assigner = new StickyBucketAssigner(DATA1_PHYSICAL_TABLE_PATH);
        RecordAccumulator accum =
                createTestRecordAccumulator(
                        (int) Duration.ofMinutes(1).toMillis(),
                        batchSize,
                        batchSize,
                        10L * batchSize,
                        assigner);
        int expectedAppends = expectedNumAppends(row, batchSize);

        for (int i = 0; i < expectedAppends; i++) {
            accum.append(createRecord(row), writeCallback, cluster);
            assertThat(getBatchNumInAccum(accum)).isOne();
            assertThat(accum.ready(cluster).readyNodes).isEmpty();
        }
        int firstBucket = assigner.assignBucket(cluster, numBuckets);
        WriteBatch firstBatch =
                accum.getReadyDeque(DATA1_PHYSICAL_TABLE_PATH, firstBucket).getFirst();

        // Overflow automatically switches buckets and appends the triggering record.
        assertThat(accum.append(createRecord(row), writeCallback, cluster).newBatchCreated)
                .isTrue();
        int secondBucket = assigner.assignBucket(cluster, numBuckets);
        assertThat(secondBucket).isNotEqualTo(firstBucket);
        assertThat(firstBatch.isClosed()).isTrue();
        assertThat(firstBatch.getRecordCount()).isEqualTo(expectedAppends);
        WriteBatch secondBatch =
                accum.getReadyDeque(DATA1_PHYSICAL_TABLE_PATH, secondBucket).getFirst();
        assertThat(secondBatch.getRecordCount()).isOne();
        for (int i = 1; i < expectedAppends; i++) {
            accum.append(createRecord(row), writeCallback, cluster);
            assertThat(assigner.assignBucket(cluster, numBuckets)).isEqualTo(secondBucket);
            assertThat(getBatchNumInAccum(accum)).isEqualTo(2);
        }

        assertThat(accum.append(createRecord(row), writeCallback, cluster).newBatchCreated)
                .isTrue();
        int thirdBucket = assigner.assignBucket(cluster, numBuckets);
        assertThat(thirdBucket).isNotEqualTo(secondBucket);
        assertThat(secondBatch.isClosed()).isTrue();
        assertThat(secondBatch.getRecordCount()).isEqualTo(expectedAppends);
        assertThat(getBatchNumInAccum(accum)).isEqualTo(3);
        assertThat(
                        accum.getReadyDeque(DATA1_PHYSICAL_TABLE_PATH, thirdBucket)
                                .getLast()
                                .getRecordCount())
                .isOne();
    }

    @Test
    void testPartialDrain() throws Exception {
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        RecordAccumulator accum = createTestRecordAccumulator(1024, 10L * 1024);
        int appends = 1024 / IndexedLogRecord.sizeOf(row) + 1;
        List<TableBucket> buckets = Arrays.asList(tb1, tb2);
        for (TableBucket tb : buckets) {
            for (int i = 0; i < appends; i++) {
                bucketAssigner.setBucketId(tb.getBucket());
                accum.append(createRecord(row), writeCallback, cluster);
            }
        }

        assertThat(accum.ready(cluster).readyNodes).isEqualTo(Collections.singleton(node1.id()));
        List<ReadyWriteBatch> batches =
                accum.drain(cluster, Collections.singleton(node1.id()), 1024).get(node1.id());
        // Due to size bound only one bucket should have been retrieved.
        assertThat(batches.size()).isEqualTo(1);
    }

    @Test
    void testFlush() throws Exception {
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        RecordAccumulator accum = createTestRecordAccumulator(4 * 1024, 64 * 1024);

        for (int i = 0; i < 100; i++) {
            bucketAssigner.setBucketId(i % 3);
            accum.append(createRecord(row), writeCallback, cluster);
            assertThat(accum.hasIncomplete()).isTrue();
        }

        assertThat(accum.ready(cluster).readyNodes.size()).isEqualTo(0);

        accum.beginFlush();
        // drain and deallocate all batches.
        Map<Integer, List<ReadyWriteBatch>> results =
                accum.drain(cluster, accum.ready(cluster).readyNodes, Integer.MAX_VALUE);
        assertThat(accum.hasIncomplete()).isTrue();

        for (List<ReadyWriteBatch> batches : results.values()) {
            for (ReadyWriteBatch readyWriteBatch : batches) {
                accum.deallocate(readyWriteBatch.writeBatch());
            }
        }

        // should be complete with no unsent records.
        accum.awaitFlushCompletion();
        assertThat(accum.hasUnDrained()).isFalse();
        assertThat(accum.hasIncomplete()).isFalse();
    }

    @Test
    void testAbortAllBatchesHandlesConcurrentCompletion() throws Exception {
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        RecordAccumulator accum = createTestRecordAccumulator(1024, 10L * 1024);
        CompletableFuture<Exception> completedFuture = new CompletableFuture<>();
        CompletableFuture<Exception> abortedFuture = new CompletableFuture<>();

        try {
            cluster = updateCluster(Arrays.asList(bucket1, bucket2));
            bucketAssigner.setBucketId(tb1.getBucket());
            accum.append(
                    createRecord(row),
                    (bucket, offset, exception) -> completedFuture.complete(exception),
                    cluster);
            bucketAssigner.setBucketId(tb2.getBucket());
            accum.append(
                    createRecord(row),
                    (bucket, offset, exception) -> abortedFuture.complete(exception),
                    cluster);

            List<ReadyWriteBatch> batches =
                    accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE)
                            .get(node1.id());
            ReadyWriteBatch completedBatch =
                    batches.stream()
                            .filter(batch -> batch.tableBucket().equals(tb1))
                            .findFirst()
                            .get();
            ReadyWriteBatch abortedBatch =
                    batches.stream()
                            .filter(batch -> batch.tableBucket().equals(tb2))
                            .findFirst()
                            .get();

            assertThat(completedBatch.writeBatch().complete()).isTrue();
            RuntimeException abortReason = new RuntimeException("fatal write failure");
            accum.abortAllBatches(abortReason);

            // A late response may still try to deallocate the batch after fatal cleanup.
            accum.deallocate(completedBatch.writeBatch());
            assertThat(accum.reEnqueue(abortedBatch)).isFalse();

            assertThat(completedFuture.get()).isNull();
            assertThat(abortedFuture.get()).isSameAs(abortReason);
            assertThat(accum.hasUnDrained()).isFalse();
            assertThat(accum.hasIncomplete()).isFalse();
        } finally {
            accum.destroyResources();
        }
    }

    @Test
    void testTableWithUnknownLeader() throws Exception {
        int batchSize = 100;
        // set batch timeout as 0 to make sure batch are always ready.
        RecordAccumulator accum = createTestRecordAccumulator(0, batchSize, batchSize, 10L * 1024);
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});

        BucketLocation bucket1 =
                new BucketLocation(DATA1_PHYSICAL_TABLE_PATH, DATA1_TABLE_ID, 0, null, serverNodes);
        // add bucket1 which leader is unknown into cluster.
        cluster = updateCluster(Collections.singletonList(bucket1));

        bucketAssigner.setBucketId(0);
        accum.append(createRecord(row), writeCallback, cluster);
        RecordAccumulator.ReadyCheckResult readyCheckResult = accum.ready(cluster);
        assertThat(readyCheckResult.unknownLeaderTables)
                .isEqualTo(Collections.singleton(DATA1_PHYSICAL_TABLE_PATH));
        assertThat(readyCheckResult.readyNodes.size()).isEqualTo(0);

        bucket1 =
                new BucketLocation(
                        DATA1_PHYSICAL_TABLE_PATH, DATA1_TABLE_ID, 0, node1.id(), serverNodes);
        // update the bucket info with leader.
        cluster = updateCluster(Collections.singletonList(bucket1));

        readyCheckResult = accum.ready(cluster);
        assertThat(readyCheckResult.unknownLeaderTables).isEmpty();
        assertThat(readyCheckResult.readyNodes.size()).isEqualTo(1);
    }

    @Test
    void testAbortBatchesCountsOnlyBatchesItAborts() throws Exception {
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        RecordAccumulator accum = createTestRecordAccumulator(4 * 1024, 64 * 1024);
        CompletableFuture<Exception> drainedFuture = new CompletableFuture<>();
        CompletableFuture<Exception> queuedFuture = new CompletableFuture<>();
        try {
            bucketAssigner.setBucketId(0);
            accum.append(
                    createRecord(row),
                    (bucket, offset, error) -> drainedFuture.complete(error),
                    cluster);
            WriteBatch drained =
                    accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE)
                            .get(node1.id())
                            .get(0)
                            .writeBatch();
            accum.append(
                    createRecord(row),
                    (bucket, offset, error) -> queuedFuture.complete(error),
                    cluster);
            // A response completes the drained batch before the Sender deallocates it.
            drained.complete();

            assertThat(
                            accum.abortBatches(
                                    DATA1_PHYSICAL_TABLE_PATH, new RuntimeException("aborted")))
                    .isOne();
            assertThat(drainedFuture.get()).isNull();
            assertThat(queuedFuture.get()).hasMessage("aborted");
            assertThat(accum.hasIncomplete()).isFalse();
        } finally {
            accum.close();
            accum.abortAllBatches(new RuntimeException("test cleanup"));
            accum.destroyResources();
        }
    }

    @Test
    void testAwaitFlushComplete() throws Exception {
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        RecordAccumulator accum = createTestRecordAccumulator(4 * 1024, 64 * 1024);
        bucketAssigner.setBucketId(0);
        accum.append(createRecord(row), writeCallback, cluster);

        accum.beginFlush();
        assertThat(accum.flushInProgress()).isTrue();
        delayedInterrupt(Thread.currentThread(), 1000L);
        assertThatThrownBy(accum::awaitFlushCompletion).isInstanceOf(InterruptedException.class);
    }

    @Test
    public void testNextReadyCheckDelay() throws Exception {
        int batchTimeout = 10;
        int batchSize = 1024;
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        // test case assumes that the records do not fill the batch completely
        RecordAccumulator accum =
                createTestRecordAccumulator(batchTimeout, batchSize, 256, 10 * batchSize);
        // Just short of going over the limit so we trigger linger time
        int appends = expectedNumAppends(row, batchSize);

        // Add data for bucket 1
        for (int i = 0; i < appends; i++) {
            bucketAssigner.setBucketId(bucket1.getBucketId());
            accum.append(createRecord(row), writeCallback, cluster);
        }
        RecordAccumulator.ReadyCheckResult result = accum.ready(cluster);
        assertThat(result.readyNodes).isEmpty();
        assertThat(result.nextReadyCheckDelayMs).isEqualTo(batchTimeout);

        clock.advanceTime(batchTimeout / 2, TimeUnit.MILLISECONDS);

        // Add data for bucket 3
        for (int i = 0; i < appends; i++) {
            bucketAssigner.setBucketId(bucket3.getBucketId());
            accum.append(createRecord(row), writeCallback, cluster);
        }
        result = accum.ready(cluster);
        assertThat(result.readyNodes).hasSize(0);
        assertThat(result.nextReadyCheckDelayMs).isEqualTo(batchTimeout / 2);

        // Append one more data for bucket1 should make the batch full and sendable immediately
        bucketAssigner.setBucketId(bucket1.getBucketId());
        accum.append(createRecord(row), writeCallback, cluster);

        result = accum.ready(cluster);
        // server for bucket1 should be ready now
        assertThat(result.readyNodes).hasSize(1).contains(node1.id());
        // Note this can actually be < batchTimeout because it may use delays from bucket that
        // aren't sendable
        // but have leaders with other sendable data.
        assertThat(result.nextReadyCheckDelayMs).isLessThanOrEqualTo(batchTimeout);
    }

    /**
     * Creates a indexed WriteRecord as the DATA1_PHYSICAL_TABLE_PATH is registered as a INDEXED
     * format , see {@link #updateCluster(List)}.
     */
    private WriteRecord createRecord(IndexedRow row) {
        return createRecord(row, DATA1_TABLE_INFO);
    }

    private WriteRecord createRecord(IndexedRow row, TableInfo tableInfo) {
        return WriteRecord.forIndexedAppend(tableInfo, DATA1_PHYSICAL_TABLE_PATH, row, null);
    }

    private TableInfo withSchemaId(int schemaId) {
        return withTableMetadata(schemaId, numBuckets);
    }

    private TableInfo withBucketCount(int bucketCount) {
        return withTableMetadata(DATA1_TABLE_INFO.getSchemaId(), bucketCount);
    }

    private TableInfo withTableMetadata(int schemaId, int bucketCount) {
        return new TableInfo(
                DATA1_TABLE_INFO.getTablePath(),
                DATA1_TABLE_INFO.getTableId(),
                schemaId,
                DATA1_TABLE_INFO.getSchema(),
                DATA1_TABLE_INFO.getBucketKeys(),
                DATA1_TABLE_INFO.getPartitionKeys(),
                bucketCount,
                DATA1_TABLE_INFO.getProperties(),
                DATA1_TABLE_INFO.getCustomProperties(),
                DATA1_TABLE_INFO.getRemoteDataDir(),
                DATA1_TABLE_INFO.getComment().orElse(null),
                DATA1_TABLE_INFO.getCreatedTime(),
                DATA1_TABLE_INFO.getModifiedTime());
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "true, true"})
    void testRetractBatchLayout(boolean useMutationType, boolean precedingLegacyUpsert)
            throws Exception {
        BucketLocation bucket =
                new BucketLocation(
                        DATA1_PHYSICAL_TABLE_PATH_PK,
                        DATA1_TABLE_ID_PK,
                        0,
                        node1.id(),
                        serverNodes);
        Cluster pkCluster =
                new Cluster(
                        Collections.singletonMap(node1.id(), node1),
                        cluster.getCoordinatorServer(),
                        Collections.singletonMap(
                                DATA1_PHYSICAL_TABLE_PATH_PK, Collections.singletonList(bucket)),
                        Collections.singletonMap(DATA1_TABLE_PATH_PK, DATA1_TABLE_ID_PK),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap());

        BinaryRow row = compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        byte[] key =
                new CompactedKeyEncoder(DATA1_ROW_TYPE, DATA1_SCHEMA_PK.getPrimaryKeyIndexes())
                        .encodeKey(row);
        WriteRecord upsert =
                useMutationType
                        ? WriteRecord.forMutation(
                                MutationType.UPSERT,
                                DATA1_TABLE_INFO_PK,
                                DATA1_PHYSICAL_TABLE_PATH_PK,
                                row,
                                key,
                                key,
                                WriteFormat.COMPACTED_KV,
                                null,
                                MergeMode.DEFAULT)
                        : WriteRecord.forUpsert(
                                DATA1_TABLE_INFO_PK,
                                DATA1_PHYSICAL_TABLE_PATH_PK,
                                row,
                                key,
                                key,
                                WriteFormat.COMPACTED_KV,
                                null,
                                MergeMode.DEFAULT);
        WriteRecord retract =
                WriteRecord.forRetract(
                        DATA1_TABLE_INFO_PK,
                        DATA1_PHYSICAL_TABLE_PATH_PK,
                        row,
                        key,
                        key,
                        WriteFormat.COMPACTED_KV,
                        null,
                        MergeMode.DEFAULT);
        WriteRecord delete =
                useMutationType
                        ? WriteRecord.forMutation(
                                MutationType.DELETE,
                                DATA1_TABLE_INFO_PK,
                                DATA1_PHYSICAL_TABLE_PATH_PK,
                                null,
                                key,
                                key,
                                WriteFormat.COMPACTED_KV,
                                null,
                                MergeMode.DEFAULT)
                        : WriteRecord.forDelete(
                                DATA1_TABLE_INFO_PK,
                                DATA1_PHYSICAL_TABLE_PATH_PK,
                                key,
                                key,
                                WriteFormat.COMPACTED_KV,
                                null,
                                MergeMode.DEFAULT);
        if (useMutationType && !precedingLegacyUpsert) {
            assertThat(upsert.getMutationType()).isEqualTo(MutationType.UPSERT);
            assertThat(retract.getMutationType()).isEqualTo(MutationType.RETRACT);
            assertThat(delete.getMutationType()).isEqualTo(MutationType.DELETE);
            assertThat(upsert.getEstimatedSizeInBytes())
                    .isEqualTo(
                            DefaultKvRecord.sizeOf(key, row, true)
                                    + DefaultKvRecordBatch.RECORD_BATCH_HEADER_SIZE);
            assertThat(delete.getEstimatedSizeInBytes())
                    .isEqualTo(
                            DefaultKvRecord.sizeOf(key, null, true)
                                    + DefaultKvRecordBatch.RECORD_BATCH_HEADER_SIZE);
            assertThat(retract.getEstimatedSizeInBytes())
                    .isEqualTo(upsert.getEstimatedSizeInBytes());
        } else if (!useMutationType) {
            assertThat(upsert.getMutationType()).isNull();
            assertThat(delete.getMutationType()).isNull();
        }
        WriteRecord first =
                precedingLegacyUpsert
                        ? WriteRecord.forUpsert(
                                DATA1_TABLE_INFO_PK,
                                DATA1_PHYSICAL_TABLE_PATH_PK,
                                row,
                                key,
                                key,
                                WriteFormat.COMPACTED_KV,
                                null,
                                MergeMode.DEFAULT)
                        : upsert;
        List<WriteRecord> records = new ArrayList<>();
        records.add(first);
        if (precedingLegacyUpsert) {
            records.add(upsert);
        }
        records.addAll(Arrays.asList(retract, upsert, delete));
        boolean[] batchFormats =
                useMutationType && !precedingLegacyUpsert
                        ? new boolean[] {true}
                        : new boolean[] {false, true};
        RecordAccumulator accum = createTestRecordAccumulator(64 * 1024, Integer.MAX_VALUE);
        try {
            for (WriteRecord record : records) {
                accum.append(record, writeCallback, pkCluster);
            }
            for (boolean typed : batchFormats) {
                List<ReadyWriteBatch> batches =
                        accum.drain(pkCluster, Collections.singleton(node1.id()), Integer.MAX_VALUE)
                                .getOrDefault(node1.id(), Collections.emptyList());
                try {
                    assertThat(batches).hasSize(1);
                    DefaultKvRecordBatch batch =
                            DefaultKvRecordBatch.pointToBytesView(
                                    batches.get(0).writeBatch().build());
                    batch.ensureValid();
                    assertThat(batch.hasMutationType()).isEqualTo(typed);
                    List<MutationType> expected = new ArrayList<>();
                    if (!typed || useMutationType) {
                        expected.add(MutationType.UPSERT);
                    }
                    if (typed) {
                        expected.addAll(
                                Arrays.asList(
                                        MutationType.RETRACT,
                                        MutationType.UPSERT,
                                        MutationType.DELETE));
                    }
                    assertThat(
                                    batch.records(
                                            KvRecordReadContext.createReadContext(
                                                    KvFormat.COMPACTED,
                                                    new TestingSchemaGetter(1, DATA1_SCHEMA))))
                            .extracting(KvRecord::getMutationType)
                            .containsExactlyElementsOf(expected);
                } finally {
                    batches.forEach(batch -> accum.deallocate(batch.writeBatch()));
                }
            }
            List<ReadyWriteBatch> leftover =
                    accum.drain(pkCluster, Collections.singleton(node1.id()), Integer.MAX_VALUE)
                            .getOrDefault(node1.id(), Collections.emptyList());
            try {
                assertThat(leftover).isEmpty();
            } finally {
                leftover.forEach(batch -> accum.deallocate(batch.writeBatch()));
            }
        } finally {
            accum.close();
            accum.destroyResources();
        }
    }

    private Cluster updateCluster(List<BucketLocation> bucketLocations) {
        Map<Integer, ServerNode> aliveTabletServersById = new HashMap<>();
        aliveTabletServersById.put(node1.id(), node1);
        aliveTabletServersById.put(node2.id(), node2);
        aliveTabletServersById.put(node3.id(), node3);

        Map<PhysicalTablePath, List<BucketLocation>> bucketsByPath = new HashMap<>();
        bucketsByPath.put(DATA1_PHYSICAL_TABLE_PATH, bucketLocations);

        Map<TablePath, Long> tableIdByPath = new HashMap<>();
        tableIdByPath.put(DATA1_TABLE_PATH, DATA1_TABLE_ID);
        Map<TablePath, TableInfo> tableInfoByPath = new HashMap<>();
        tableInfoByPath.put(DATA1_TABLE_PATH, DATA1_TABLE_INFO);
        return new Cluster(
                aliveTabletServersById,
                new ServerNode(0, "localhost", 89, ServerType.COORDINATOR),
                bucketsByPath,
                tableIdByPath,
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap());
    }

    private void delayedInterrupt(final Thread thread, final long delayMs) {
        Thread t =
                new Thread(
                        () -> {
                            try {
                                Thread.sleep(delayMs);
                            } catch (InterruptedException e) {
                                throw new RuntimeException(e);
                            }
                            thread.interrupt();
                        });
        t.start();
    }

    private void verifyTableBucketInBatches(
            Map<Integer, List<ReadyWriteBatch>> nodeBatches, TableBucket... tb) {
        List<TableBucket> tableBucketsInBatch = new ArrayList<>();
        nodeBatches.forEach(
                (bucket, batches) -> {
                    List<TableBucket> tbList =
                            batches.stream()
                                    .map(ReadyWriteBatch::tableBucket)
                                    .collect(Collectors.toList());
                    tableBucketsInBatch.addAll(tbList);
                });
        assertThat(tableBucketsInBatch).containsExactlyInAnyOrder(tb);
    }

    @Test
    void testDrainContinuesWhenBucketAtMaxInflight() throws Exception {
        int batchSize = 1024;
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofMillis(0));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, new MemorySize(10L * batchSize));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE, new MemorySize(256));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, new MemorySize(batchSize));

        IdempotenceManager idempotenceManager =
                new IdempotenceManager(true, /* maxInflightPerBucket */ 1, null, null);
        idempotenceManager.setWriterId(1L);

        RecordAccumulator accum =
                new RecordAccumulator(
                        conf,
                        idempotenceManager,
                        TestingWriterMetricGroup.newInstance(),
                        clock,
                        (tableInfo, path) -> bucketAssigner);

        cluster = updateCluster(Arrays.asList(bucket1, bucket2));
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});

        // Drain both buckets so each has 1 in-flight batch.
        bucketAssigner.setBucketId(tb1.getBucket());
        accum.append(createRecord(row), writeCallback, cluster);
        bucketAssigner.setBucketId(tb2.getBucket());
        accum.append(createRecord(row), writeCallback, cluster);

        Map<Integer, List<ReadyWriteBatch>> firstDrain =
                accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE);
        List<ReadyWriteBatch> firstBatches = firstDrain.get(node1.id());
        assertThat(firstBatches).hasSize(2);

        // Complete only tb2, leaving tb1 at max in-flight.
        ReadyWriteBatch tb2Batch =
                firstBatches.stream().filter(b -> b.tableBucket().equals(tb2)).findFirst().get();
        idempotenceManager.handleCompletedBatch(tb2Batch);

        // Append again to both. On drain, tb1 should be skipped but tb2 should still be drained.
        bucketAssigner.setBucketId(tb1.getBucket());
        accum.append(createRecord(row), writeCallback, cluster);
        bucketAssigner.setBucketId(tb2.getBucket());
        accum.append(createRecord(row), writeCallback, cluster);

        Map<Integer, List<ReadyWriteBatch>> secondDrain =
                accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE);
        List<ReadyWriteBatch> secondBatches = secondDrain.get(node1.id());
        assertThat(secondBatches).hasSize(1);
        assertThat(secondBatches.get(0).tableBucket()).isEqualTo(tb2);
    }

    /** Return the offset delta. */
    private int expectedNumAppends(IndexedRow row, int batchSize) {
        int size = recordBatchHeaderSize(CURRENT_LOG_MAGIC_VALUE);
        int offsetDelta = 0;
        while (true) {
            int recordSize = IndexedLogRecord.sizeOf(row);
            if (size + recordSize > batchSize) {
                return offsetDelta;
            }
            offsetDelta += 1;
            size += recordSize;
        }
    }

    private RecordAccumulator createTestRecordAccumulator(int batchSize, long totalSize) {
        return createTestRecordAccumulator(5000, batchSize, 256, totalSize);
    }

    private RecordAccumulator createTestRecordAccumulator(
            int batchTimeoutMs, int batchSize, int pageSize, long totalSize) {
        return createTestRecordAccumulator(
                batchTimeoutMs, batchSize, pageSize, totalSize, bucketAssigner);
    }

    private RecordAccumulator createTestRecordAccumulator(
            int batchTimeoutMs,
            int batchSize,
            int pageSize,
            long totalSize,
            BucketAssigner assigner) {
        return createTestRecordAccumulator(
                batchTimeoutMs,
                batchSize,
                pageSize,
                totalSize,
                assigner,
                TestingWriterMetricGroup.newInstance());
    }

    private RecordAccumulator createTestRecordAccumulator(
            int batchTimeoutMs,
            int batchSize,
            int pageSize,
            long totalSize,
            BucketAssigner assigner,
            TestingWriterMetricGroup metrics) {
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofMillis(batchTimeoutMs));
        // TODO client writer buffer maybe removed.
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, new MemorySize(totalSize));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE, new MemorySize(pageSize));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, new MemorySize(batchSize));
        // Use a small max throttle to keep test latencies tight; quadratic curve applies.
        conf.set(ConfigOptions.CLIENT_WRITER_KV_BACKPRESSURE_MAX_THROTTLE, Duration.ofMillis(1000));
        return new RecordAccumulator(
                conf,
                new IdempotenceManager(
                        false,
                        conf.getInt(ConfigOptions.CLIENT_WRITER_MAX_INFLIGHT_REQUESTS_PER_BUCKET),
                        GatewayClientProxy.createGatewayProxy(
                                () -> cluster.getRandomTabletServer(),
                                RpcClient.create(conf, TestingClientMetricGroup.newInstance()),
                                TabletServerGateway.class),
                        null),
                metrics,
                clock,
                (tableInfo, path) -> assigner);
    }

    private long getTestBatchSize(BinaryRow row) {
        return recordBatchHeaderSize(CURRENT_LOG_MAGIC_VALUE)
                + DefaultKvRecord.sizeOf(new byte[4], row);
    }

    private int getBatchNumInAccum(RecordAccumulator accum) {
        Deque<WriteBatch> bucketBatches1 =
                accum.getReadyDeque(DATA1_PHYSICAL_TABLE_PATH, tb1.getBucket());
        Deque<WriteBatch> bucketBatches2 =
                accum.getReadyDeque(DATA1_PHYSICAL_TABLE_PATH, tb2.getBucket());
        Deque<WriteBatch> bucketBatches3 =
                accum.getReadyDeque(DATA1_PHYSICAL_TABLE_PATH, tb3.getBucket());
        return (bucketBatches1 == null ? 0 : bucketBatches1.size())
                + (bucketBatches2 == null ? 0 : bucketBatches2.size())
                + (bucketBatches3 == null ? 0 : bucketBatches3.size());
    }

    // ---- Backpressure throttle tests ----

    @Test
    void testIsThrottledReturnsFalseWhenNoThrottle() {
        RecordAccumulator accum = createTestRecordAccumulator(1024, Integer.MAX_VALUE);
        assertThat(accum.isThrottled(tb1)).isFalse();
    }

    @Test
    void testUpdateThrottleWithPositivePressure() {
        RecordAccumulator accum = createTestRecordAccumulator(1024, Integer.MAX_VALUE);
        // pressure = 0.5 -> delay = 1000 * 0.5^2 = 250ms
        accum.updateThrottle(tb1, 0.5f);
        assertThat(accum.isThrottled(tb1)).isTrue();

        // Advance time past the throttle
        clock.advanceTime(Duration.ofMillis(251));
        assertThat(accum.isThrottled(tb1)).isFalse();
    }

    @Test
    void testUpdateThrottleWithHighPressure() {
        RecordAccumulator accum = createTestRecordAccumulator(1024, Integer.MAX_VALUE);
        // pressure = 0.9 -> delay = 1000 * 0.9^2 = 810ms
        accum.updateThrottle(tb1, 0.9f);
        assertThat(accum.isThrottled(tb1)).isTrue();

        clock.advanceTime(Duration.ofMillis(500));
        assertThat(accum.isThrottled(tb1)).isTrue();

        clock.advanceTime(Duration.ofMillis(311));
        assertThat(accum.isThrottled(tb1)).isFalse();
    }

    @Test
    void testUpdateThrottleWithFullPressure() {
        RecordAccumulator accum = createTestRecordAccumulator(1024, Integer.MAX_VALUE);
        // Full pressure (internal hard-rejection value): stalls the bucket for the full max
        // throttle window.
        accum.updateThrottle(tb1, 1.0f);
        assertThat(accum.isThrottled(tb1)).isTrue();

        // Still throttled within the configured max throttle window.
        clock.advanceTime(Duration.ofMillis(999));
        assertThat(accum.isThrottled(tb1)).isTrue();

        // Released exactly when the window elapses.
        clock.advanceTime(Duration.ofMillis(2));
        assertThat(accum.isThrottled(tb1)).isFalse();
    }

    @Test
    void testUpdateThrottleRecovery() {
        RecordAccumulator accum = createTestRecordAccumulator(1024, Integer.MAX_VALUE);
        // First apply pressure
        accum.updateThrottle(tb1, 0.5f);
        assertThat(accum.isThrottled(tb1)).isTrue();

        // Then recover with pressure=0
        accum.updateThrottle(tb1, 0f);
        assertThat(accum.isThrottled(tb1)).isFalse();
    }

    @Test
    void testThrottleMaintenanceEvictsMetadataAndTimeBasedState() throws Exception {
        RecordAccumulator accum = createDiskAccumulator(new ExponentialBackoff(1000, 2, 1000, 0));
        ReadyWriteBatch batch = appendAndDrain(accum, 0);
        accum.updateThrottle(tb1, 1.0f);
        accum.backoffAfterDiskWriteLocked(batch);

        Cluster clusterWithoutBucket = updateCluster(Collections.singletonList(bucket2));
        accum.maybeEvictStaleThrottleState(clusterWithoutBucket);
        assertThat(accum.isThrottled(tb1)).isFalse();
        assertThat(accum.diskWriteBackoffCount()).isOne();

        clock.advanceTime(Duration.ofSeconds(1));
        accum.maybeEvictStaleThrottleState(clusterWithoutBucket);
        assertThat(accum.diskWriteBackoffCount()).isZero();
        accum.abortAllBatches(new RuntimeException("test cleanup"));
        accum.destroyResources();
    }

    @Test
    void testThrottledBucketSkippedInDrain() throws Exception {
        IndexedRow row = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        long batchSize = getTestBatchSize(row);
        RecordAccumulator accum = createTestRecordAccumulator((int) batchSize, Integer.MAX_VALUE);
        cluster = updateCluster(Arrays.asList(bucket1, bucket2, bucket3));

        // Append records to tb1 and tb2. Both tb1 and tb2 lead on node1, so draining node1
        // should only return tb2 when tb1 is throttled.
        bucketAssigner.setBucketId(0);
        accum.append(createRecord(row), writeCallback, cluster);
        bucketAssigner.setBucketId(1);
        accum.append(createRecord(row), writeCallback, cluster);

        // Throttle tb1
        accum.updateThrottle(tb1, 0.5f);

        // Drain should only produce batches for tb2 (tb1 is throttled)
        Map<Integer, List<ReadyWriteBatch>> batches =
                accum.drain(
                        cluster,
                        new HashSet<>(Collections.singletonList(node1.id())),
                        Integer.MAX_VALUE);
        // tb2 should be in the batches, tb1 should not
        List<ReadyWriteBatch> node1Batches = batches.get(node1.id());
        assertThat(node1Batches)
                .isNotNull()
                .extracting(ReadyWriteBatch::tableBucket)
                .containsExactly(tb2);
    }

    @Test
    void testDiskBackoffIncreasesAndExpiresAtDeadline() throws Exception {
        RecordAccumulator accum = createDiskAccumulator(new ExponentialBackoff(1000, 2, 10000, 0));
        ReadyWriteBatch batch = appendAndDrain(accum, 0);
        for (long delay : new long[] {1000, 2000, 4000, 8000, 10000, 10000}) {
            assertThat(accum.backoffAfterDiskWriteLocked(batch)).isEqualTo(delay);
            accum.reEnqueue(batch);
            assertThat(accum.ready(cluster).readyNodes).isEmpty();
            assertThat(accum.ready(cluster).nextReadyCheckDelayMs).isEqualTo(delay);
            // Repeated readiness checks must neither resample nor extend the deadline.
            assertThat(accum.ready(cluster).nextReadyCheckDelayMs).isEqualTo(delay);
            clock.advanceTime(Duration.ofMillis(delay - 1));
            assertThat(accum.ready(cluster).nextReadyCheckDelayMs).isOne();
            assertThat(accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE))
                    .isEmpty();
            clock.advanceTime(Duration.ofMillis(1));
            assertThat(accum.ready(cluster).readyNodes).containsExactly(node1.id());
            assertThat(
                            accum.drain(
                                            cluster,
                                            Collections.singleton(node1.id()),
                                            Integer.MAX_VALUE)
                                    .get(node1.id()))
                    .extracting(ReadyWriteBatch::writeBatch)
                    .containsExactly(batch.writeBatch());
        }
        accum.abortAllBatches(new RuntimeException("test cleanup"));
        accum.destroyResources();
    }

    @Test
    void testRetriableWriteBackoffIncreasesAndExpiresAtDeadline() throws Exception {
        RecordAccumulator accum =
                createBackoffAccumulator(
                        new ExponentialBackoff(100, 2, 1000, 0),
                        new ExponentialBackoff(1000, 2, 10000, 0));
        ReadyWriteBatch batch = appendAndDrain(accum, 0);
        for (long delay : new long[] {100, 200, 400, 800, 1000, 1000}) {
            assertThat(accum.backoffAfterRetriableWrite(batch)).isEqualTo(delay);
            accum.reEnqueue(batch);
            assertThat(accum.ready(cluster).readyNodes).isEmpty();
            assertThat(accum.ready(cluster).nextReadyCheckDelayMs).isEqualTo(delay);
            assertThat(accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE))
                    .isEmpty();
            clock.advanceTime(Duration.ofMillis(delay));
            assertThat(
                            accum.drain(
                                            cluster,
                                            Collections.singleton(node1.id()),
                                            Integer.MAX_VALUE)
                                    .get(node1.id()))
                    .extracting(ReadyWriteBatch::writeBatch)
                    .containsExactly(batch.writeBatch());
        }
        accum.abortAllBatches(new RuntimeException("test cleanup"));
        accum.destroyResources();
    }

    @Test
    void testDiskBackoffDoesNotBlockHealthyBucketsOrUnknownMetadata() throws Exception {
        RecordAccumulator accum = createDiskAccumulator(new ExponentialBackoff(1000, 2, 10000, 0));
        ReadyWriteBatch blocked = appendAndDrain(accum, 0);
        accum.backoffAfterDiskWriteLocked(blocked);
        accum.reEnqueue(blocked);
        appendDiskTestRecord(accum, 1);
        appendDiskTestRecord(accum, 2);
        assertThat(accum.ready(cluster).readyNodes)
                .containsExactlyInAnyOrder(node1.id(), node2.id());
        Map<Integer, List<ReadyWriteBatch>> drained =
                accum.drain(
                        cluster,
                        new HashSet<>(Arrays.asList(node1.id(), node2.id())),
                        Integer.MAX_VALUE);
        assertThat(drained.get(node1.id()))
                .extracting(ReadyWriteBatch::tableBucket)
                .containsExactly(tb2);
        assertThat(drained.get(node2.id()))
                .extracting(ReadyWriteBatch::tableBucket)
                .containsExactly(tb3);
        // Even a caller supplying a ready node cannot bypass the disk gate.
        assertThat(accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE))
                .isEmpty();
        Cluster unknownLeaderCluster = updateCluster(Collections.singletonList(bucket2));
        assertThat(accum.ready(unknownLeaderCluster).unknownLeaderTables)
                .contains(DATA1_PHYSICAL_TABLE_PATH);
        assertThat(accum.ready(unknownLeaderCluster).nextReadyCheckDelayMs).isZero();
        accum.abortAllBatches(new RuntimeException("test cleanup"));
        accum.destroyResources();
    }

    @Test
    void testWriteBackoffsAreIndependentDuringFlushAndClose() throws Exception {
        RecordAccumulator accum =
                createBackoffAccumulator(
                        new ExponentialBackoff(2000, 2, 2000, 0),
                        new ExponentialBackoff(1000, 2, 10000, 0));
        ReadyWriteBatch batch = appendAndDrain(accum, 0);
        accum.backoffAfterRetriableWrite(batch);
        accum.backoffAfterDiskWriteLocked(batch);
        accum.reEnqueue(batch);
        // Installing a new gate cannot advance eligibility.
        assertThat(accum.updateThrottle(tb1, 1.0f)).isFalse();
        assertThat(accum.ready(cluster).nextReadyCheckDelayMs).isEqualTo(3000);
        // Shortening KV from three seconds to 30 ms advances the effective gate to the two-second
        // general retry deadline.
        assertThat(accum.updateThrottle(tb1, 0.1f)).isTrue();
        assertThat(accum.ready(cluster).nextReadyCheckDelayMs).isEqualTo(2000);
        // Clearing KV does not advance eligibility again while the retry gate still dominates.
        assertThat(accum.updateThrottle(tb1, 0f)).isFalse();
        accum.beginFlush();
        accum.close();
        assertThat(accum.ready(cluster).readyNodes).isEmpty();
        assertThat(accum.ready(cluster).nextReadyCheckDelayMs).isEqualTo(2000);
        assertThat(accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE))
                .isEmpty();
        clock.advanceTime(Duration.ofSeconds(1));
        assertThat(accum.ready(cluster).nextReadyCheckDelayMs).isEqualTo(1000);
        clock.advanceTime(Duration.ofSeconds(1));
        assertThat(accum.ready(cluster).readyNodes).containsExactly(node1.id());
        accum.abortAllBatches(new RuntimeException("test cleanup"));
        accum.destroyResources();
        assertThat(accum.retriableWriteBackoffCount()).isZero();
        assertThat(accum.diskWriteBackoffCount()).isZero();
        assertThat(accum.backoffAfterRetriableWrite(batch)).isZero();
        assertThat(accum.backoffAfterDiskWriteLocked(batch)).isZero();
    }

    @Test
    void testConcurrentDiskBackoffsNeverShortenDeadlineAndSweepEmptyQueues() throws Exception {
        RecordAccumulator accum = createDiskAccumulator(new ExponentialBackoff(1000, 2, 10000, 0));
        ReadyWriteBatch shortBatch = appendAndDrain(accum, 0);
        ReadyWriteBatch longBatch = appendAndDrain(accum, 0);
        for (int i = 0; i < 4; i++) {
            longBatch.writeBatch().reEnqueued();
        }
        for (int i = 0; i < 50; i++) {
            CompletableFuture.allOf(
                            CompletableFuture.runAsync(
                                    () -> accum.backoffAfterDiskWriteLocked(shortBatch)),
                            CompletableFuture.runAsync(
                                    () -> accum.backoffAfterDiskWriteLocked(longBatch)),
                            CompletableFuture.runAsync(
                                    () -> accum.maybeEvictStaleThrottleState(cluster)))
                    .get();
            assertThat(accum.diskWriteBackoffRemainingMs(tb1)).isEqualTo(10000);
        }
        clock.advanceTime(Duration.ofSeconds(10));
        // Race expiry cleanup with a new rejection. Conditional removal must preserve the new gate.
        CompletableFuture.allOf(
                        CompletableFuture.runAsync(
                                () -> accum.maybeEvictStaleThrottleState(cluster)),
                        CompletableFuture.runAsync(() -> accum.diskWriteBackoffRemainingMs(tb1)),
                        CompletableFuture.runAsync(
                                () -> accum.backoffAfterDiskWriteLocked(longBatch)))
                .get();
        assertThat(accum.diskWriteBackoffRemainingMs(tb1)).isEqualTo(10000);
        assertThat(accum.hasUnDrained()).isFalse();
        clock.advanceTime(Duration.ofSeconds(10));
        accum.maybeEvictStaleThrottleState(cluster);
        assertThat(accum.diskWriteBackoffCount()).isZero();
        accum.abortAllBatches(new RuntimeException("test cleanup"));
        accum.destroyResources();
    }

    @Test
    void testDiskBackoffHandlesNanosecondWrapAndRoundsUp() throws Exception {
        clock.advanceTime(Long.MAX_VALUE - clock.nanoseconds() - 500000, TimeUnit.NANOSECONDS);
        RecordAccumulator accum = createDiskAccumulator(new ExponentialBackoff(1, 2, 1, 0));
        ReadyWriteBatch batch = appendAndDrain(accum, 0);
        assertThat(accum.backoffAfterDiskWriteLocked(batch)).isOne();
        clock.advanceTime(999999, TimeUnit.NANOSECONDS);
        assertThat(accum.diskWriteBackoffRemainingMs(tb1)).isOne();
        clock.advanceTime(1, TimeUnit.NANOSECONDS);
        assertThat(accum.diskWriteBackoffRemainingMs(tb1)).isZero();
        accum.abortAllBatches(new RuntimeException("test cleanup"));
        accum.destroyResources();
    }

    @Test
    void testProductionDiskBackoffJitterAndMinimumDelay() throws Exception {
        RecordAccumulator accum = createDiskAccumulator(null);
        ReadyWriteBatch batch = appendAndDrain(accum, 0);
        for (int attempt = 0; attempt < 8; attempt++) {
            long baseDelay = Math.min(1000L << attempt, 10000L);
            long delay = accum.backoffAfterDiskWriteLocked(batch);
            assertThat(delay)
                    .isBetween(
                            (long) (baseDelay * 0.8), Math.min((long) (baseDelay * 1.2), 10000L));
            clock.advanceTime(Duration.ofMillis(delay));
            batch.writeBatch().reEnqueued();
        }
        accum.abortAllBatches(new RuntimeException("test cleanup"));
        accum.destroyResources();

        accum = createDiskAccumulator(new ExponentialBackoff(0, 2, 0, 0));
        batch = appendAndDrain(accum, 0);
        assertThat(accum.backoffAfterDiskWriteLocked(batch)).isOne();
        accum.abortAllBatches(new RuntimeException("test cleanup"));
        accum.destroyResources();
    }

    @Test
    void testInvalidDiskBackoffConfiguration() {
        Duration[][] invalid = {
            {Duration.ZERO, Duration.ofSeconds(10)},
            {Duration.ofNanos(999999), Duration.ofSeconds(10)},
            {Duration.ofMillis(-1), Duration.ofSeconds(10)},
            {Duration.ofSeconds(11), Duration.ofSeconds(10)},
            {Duration.ofMillis(1), Duration.ofMillis((long) Integer.MAX_VALUE + 1)},
            {Duration.ofMillis(1), Duration.ofSeconds(Long.MAX_VALUE)}
        };
        for (Duration[] values : invalid) {
            conf.set(ConfigOptions.CLIENT_WRITER_DISK_WRITE_LOCKED_BACKOFF, values[0]);
            conf.set(ConfigOptions.CLIENT_WRITER_DISK_WRITE_LOCKED_BACKOFF_MAX, values[1]);
            assertThatThrownBy(() -> createDiskAccumulator(null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("client.writer.disk-write-locked.backoff");
        }
    }

    @Test
    void testInvalidRetriableWriteBackoffConfiguration() {
        Duration[][] invalid = {
            {Duration.ofMillis(-1), Duration.ofSeconds(1)},
            {Duration.ofSeconds(2), Duration.ofSeconds(1)},
            {Duration.ZERO, Duration.ofMillis((long) Integer.MAX_VALUE + 1)},
            {Duration.ZERO, Duration.ofSeconds(Long.MAX_VALUE)}
        };
        for (Duration[] values : invalid) {
            conf.set(ConfigOptions.CLIENT_WRITER_RETRY_BACKOFF, values[0]);
            conf.set(ConfigOptions.CLIENT_WRITER_RETRY_BACKOFF_MAX, values[1]);
            assertThatThrownBy(() -> createDiskAccumulator(null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("client.writer.retry-backoff");
        }
    }

    private RecordAccumulator createDiskAccumulator(ExponentialBackoff backoff) {
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ZERO);
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, new MemorySize(1024 * 1024));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, new MemorySize(1024));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE, new MemorySize(256));
        IdempotenceManager manager = new IdempotenceManager(false, 5, null, null);
        return backoff == null
                ? new RecordAccumulator(
                        conf,
                        manager,
                        TestingWriterMetricGroup.newInstance(),
                        clock,
                        (tableInfo, path) -> bucketAssigner)
                : new RecordAccumulator(
                        conf,
                        manager,
                        TestingWriterMetricGroup.newInstance(),
                        clock,
                        backoff,
                        (tableInfo, path) -> bucketAssigner);
    }

    private RecordAccumulator createBackoffAccumulator(
            ExponentialBackoff retryBackoff, ExponentialBackoff diskBackoff) {
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ZERO);
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, new MemorySize(1024 * 1024));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, new MemorySize(1024));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE, new MemorySize(256));
        IdempotenceManager manager = new IdempotenceManager(false, 5, null, null);
        return new RecordAccumulator(
                conf,
                manager,
                TestingWriterMetricGroup.newInstance(),
                clock,
                retryBackoff,
                diskBackoff,
                (tableInfo, path) -> bucketAssigner);
    }

    private void appendDiskTestRecord(RecordAccumulator accum, int bucket) throws Exception {
        bucketAssigner.setBucketId(bucket);
        accum.append(
                createRecord(indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"})),
                (tb, offset, error) -> {},
                cluster);
    }

    private ReadyWriteBatch appendAndDrain(RecordAccumulator accum, int bucket) throws Exception {
        appendDiskTestRecord(accum, bucket);
        return accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE)
                .get(node1.id())
                .get(0);
    }

    @Test
    void testAppendDoesNotLoseRecordWhenDynamicBatchSizeShrinks() throws Exception {
        int pageSize = 512;
        int batchSize = 4096;
        // The dynamic estimate starts at batchSize and floors at 2 * pageSize.
        conf.set(ConfigOptions.CLIENT_WRITER_DYNAMIC_BATCH_SIZE_ENABLED, true);
        RecordAccumulator accum =
                createTestRecordAccumulator(0, batchSize, pageSize, 10L * batchSize);
        try {
            // Drive the per-table dynamic batch-size estimate down to its floor by repeatedly
            // draining tiny batches.
            IndexedRow smallRow = indexedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
            for (int i = 0; i < 100; i++) {
                bucketAssigner.setBucketId(0);
                accum.append(createRecord(smallRow), writeCallback, cluster);
                drainAndDeallocate(accum, cluster);
            }

            // A record that no longer fits the shrunk estimate (floor writeLimit = 2 * pageSize)
            // but is still within the static batch size: this is the data-loss window.
            int floorWriteLimit = 2 * pageSize;
            IndexedRow largeRow =
                    indexedRow(
                            DATA1_ROW_TYPE,
                            new Object[] {1, new String(new char[2000]).replace('\0', 'x')});
            WriteRecord largeRecord = createRecord(largeRow);
            assertThat(largeRecord.getEstimatedSizeInBytes())
                    .isGreaterThan(floorWriteLimit)
                    .isLessThanOrEqualTo(batchSize);

            bucketAssigner.setBucketId(0);
            accum.append(largeRecord, writeCallback, cluster);

            // Without the fix the record is silently dropped, leaving only an empty batch.
            WriteBatch batch = drainSingleNonEmptyBatch(accum, cluster);
            assertThat(batch).isNotNull();
            assertThat(batch.getRecordCount()).isEqualTo(1);

            MemoryLogRecords memoryLogRecords = MemoryLogRecords.pointToBytesView(batch.build());
            try (LogRecordReadContext readContext =
                            LogRecordReadContext.createIndexedReadContext(
                                    DATA1_ROW_TYPE, DATA1_TABLE_INFO.getSchemaId(), schemaGetter);
                    CloseableIterator<LogRecord> iter =
                            memoryLogRecords.batches().iterator().next().records(readContext)) {
                assertThat(iter.hasNext()).isTrue();
                LogRecord record = iter.next();
                assertThat(record.getRow()).isEqualTo(largeRow);
                assertThat(iter.hasNext()).isFalse();
            }
        } finally {
            accum.abortAllBatches(new RuntimeException("test cleanup"));
            accum.destroyResources();
        }
    }

    @Test
    void testAppendDoesNotLoseKvRecordWhenDynamicBatchSizeShrinks() throws Exception {
        int pageSize = 512;
        int batchSize = 4096;
        conf.set(ConfigOptions.CLIENT_WRITER_DYNAMIC_BATCH_SIZE_ENABLED, true);
        RecordAccumulator accum =
                createTestRecordAccumulator(0, batchSize, pageSize, 10L * batchSize);
        Cluster pkCluster =
                updateClusterForPk(
                        Collections.singletonList(
                                new BucketLocation(
                                        DATA1_PHYSICAL_TABLE_PATH_PK,
                                        DATA1_TABLE_ID_PK,
                                        0,
                                        node1.id(),
                                        serverNodes)));
        CompactedKeyEncoder keyEncoder =
                new CompactedKeyEncoder(DATA1_ROW_TYPE, DATA1_SCHEMA_PK.getPrimaryKeyIndexes());
        try {
            // Drive the per-table dynamic batch-size estimate down to its floor.
            BinaryRow smallRow = compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
            byte[] smallKey = keyEncoder.encodeKey(smallRow);
            for (int i = 0; i < 100; i++) {
                bucketAssigner.setBucketId(0);
                accum.append(createKvRecord(smallRow, smallKey), writeCallback, pkCluster);
                drainAndDeallocate(accum, pkCluster);
            }

            int floorWriteLimit = 2 * pageSize;
            BinaryRow largeRow =
                    compactedRow(
                            DATA1_ROW_TYPE,
                            new Object[] {1, new String(new char[2000]).replace('\0', 'x')});
            byte[] largeKey = keyEncoder.encodeKey(largeRow);
            WriteRecord largeRecord = createKvRecord(largeRow, largeKey);
            assertThat(largeRecord.getEstimatedSizeInBytes())
                    .isGreaterThan(floorWriteLimit)
                    .isLessThanOrEqualTo(batchSize);

            bucketAssigner.setBucketId(0);
            accum.append(largeRecord, writeCallback, pkCluster);

            WriteBatch batch = drainSingleNonEmptyBatch(accum, pkCluster);
            assertThat(batch).isNotNull();
            assertThat(batch.getRecordCount()).isEqualTo(1);

            DefaultKvRecordBatch kvRecords = DefaultKvRecordBatch.pointToBytesView(batch.build());
            Iterator<KvRecord> iterator =
                    kvRecords
                            .records(
                                    KvRecordReadContext.createReadContext(
                                            KvFormat.COMPACTED,
                                            new TestingSchemaGetter(1, DATA1_SCHEMA)))
                            .iterator();
            assertThat(iterator.hasNext()).isTrue();
            KvRecord kvRecord = iterator.next();
            assertThat(toArray(kvRecord.getKey())).isEqualTo(largeKey);
            assertThat(kvRecord.getRow()).isEqualTo(largeRow);
            assertThat(iterator.hasNext()).isFalse();
        } finally {
            accum.abortAllBatches(new RuntimeException("test cleanup"));
            accum.destroyResources();
        }
    }

    private WriteRecord createKvRecord(BinaryRow row, byte[] key) {
        return WriteRecord.forUpsert(
                DATA1_TABLE_INFO_PK,
                DATA1_PHYSICAL_TABLE_PATH_PK,
                row,
                key,
                key,
                WriteFormat.COMPACTED_KV,
                null,
                MergeMode.DEFAULT);
    }

    private void drainAndDeallocate(RecordAccumulator accum, Cluster cluster) throws Exception {
        Map<Integer, List<ReadyWriteBatch>> drained =
                accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE);
        for (List<ReadyWriteBatch> batches : drained.values()) {
            for (ReadyWriteBatch readyWriteBatch : batches) {
                accum.deallocate(readyWriteBatch.writeBatch());
            }
        }
    }

    private WriteBatch drainSingleNonEmptyBatch(RecordAccumulator accum, Cluster cluster)
            throws Exception {
        List<ReadyWriteBatch> batches =
                accum.drain(cluster, Collections.singleton(node1.id()), Integer.MAX_VALUE)
                        .get(node1.id());
        if (batches == null) {
            return null;
        }
        return batches.stream()
                .map(ReadyWriteBatch::writeBatch)
                .filter(batch -> batch.getRecordCount() > 0)
                .findFirst()
                .orElse(null);
    }

    private Cluster updateClusterForPk(List<BucketLocation> bucketLocations) {
        Map<Integer, ServerNode> aliveTabletServersById = new HashMap<>();
        aliveTabletServersById.put(node1.id(), node1);
        aliveTabletServersById.put(node2.id(), node2);
        aliveTabletServersById.put(node3.id(), node3);

        Map<PhysicalTablePath, List<BucketLocation>> bucketsByPath = new HashMap<>();
        bucketsByPath.put(DATA1_PHYSICAL_TABLE_PATH_PK, bucketLocations);

        Map<TablePath, Long> tableIdByPath = new HashMap<>();
        tableIdByPath.put(DATA1_TABLE_PATH_PK, DATA1_TABLE_ID_PK);
        return new Cluster(
                aliveTabletServersById,
                new ServerNode(0, "localhost", 89, ServerType.COORDINATOR),
                bucketsByPath,
                tableIdByPath,
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap());
    }
}
