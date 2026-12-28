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

package org.apache.fluss.kafka.transcode;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.bucketing.BucketingFunction;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.format.KafkaFormatFactoryRegistry;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.KafkaTableSchema;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.RowPartitionGetter;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.utils.PartitionUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Groups Kafka records by Fluss partition and converts each group to an Arrow WAL batch. */
@Internal
@ThreadSafe
public final class KafkaPartitionedRecordConverter implements AutoCloseable {
    private final KafkaFormatFactoryRegistry formats = new KafkaFormatFactoryRegistry();
    private final KafkaCompiledWritePlanCache writePlanCache = new KafkaCompiledWritePlanCache();
    private final ArrowKafkaRecordTranscoder arrowEncoder;

    /** Creates a converter using shared memory resources owned and closed by the caller. */
    public KafkaPartitionedRecordConverter(
            BufferAllocator arrowBufferAllocator, LazyMemorySegmentPool memorySegmentPool) {
        arrowEncoder = new ArrowKafkaRecordTranscoder(arrowBufferAllocator, memorySegmentPool);
    }

    /**
     * Decodes records in input order and groups their rows by validated partition name.
     *
     * <p>Rows can borrow record data, so callers must keep the input alive until encoding finishes.
     */
    public GroupedPartitionRows groupByPartition(
            int kafkaPartitionId, List<Record> records, TableInfo tableInfo, int maxTargets) {
        checkArgument(
                kafkaPartitionId >= 0 && kafkaPartitionId < tableInfo.getNumBuckets(),
                "Kafka partition ID is outside the table bucket range.");
        checkArgument(!records.isEmpty(), "Cannot encode an empty Kafka partition.");
        checkArgument(tableInfo.isPartitioned(), "The table must be partitioned.");
        checkArgument(maxTargets > 0, "The maximum target count must be positive.");
        checkArgument(
                tableInfo.getSchemaId() <= Short.MAX_VALUE,
                "schemaId shouldn't be greater than the max value of short: %s",
                Short.MAX_VALUE);
        KafkaTopicWritePlan plan =
                writePlanCache.getOrCompile(
                        tableInfo,
                        () ->
                                new KafkaTopicWritePlan(
                                        KafkaTableSchema.resolve(tableInfo.toTableDescriptor()),
                                        formats));
        long ingestionTime = System.currentTimeMillis();
        RowPartitionGetter partitionGetter =
                new RowPartitionGetter(tableInfo.getRowType(), tableInfo.getPartitionKeys());
        KeyEncoder bucketKeyEncoder = createBucketKeyEncoder(tableInfo);
        Map<String, PartitionRows> flussPartitionRows = new LinkedHashMap<>();
        for (Record record : records) {
            GenericRow row = plan.rowAssembler().assemble(record, kafkaPartitionId, ingestionTime);
            String flussPartitionName = flussPartitionName(row, tableInfo, partitionGetter);
            byte[] encodedBucketKey =
                    bucketKeyEncoder != null
                            ? encodeBucketKey(row, tableInfo, bucketKeyEncoder)
                            : null;
            flussPartitionRows
                    .computeIfAbsent(
                            flussPartitionName,
                            ignored -> new PartitionRows(bucketKeyEncoder != null))
                    .add(row, encodedBucketKey);
            // Each distinct Fluss partition requires at least one physical write target.
            checkTargetCount(flussPartitionRows.size(), maxTargets);
        }
        return new GroupedPartitionRows(flussPartitionRows);
    }

    /**
     * Encodes the groups from {@link #groupByPartition} using validated metadata for each name.
     * Each target owns its WAL bytes. The converter releases pooled pages and clears each group's
     * row list before encoding the next group.
     */
    public List<EncodedTarget> encodePartitions(
            int kafkaPartitionId,
            TableInfo tableInfo,
            GroupedPartitionRows flussPartitionRows,
            Map<String, PartitionMetadata> flussPartitions,
            int maxTargets,
            long maxOutputBytes)
            throws Exception {
        checkArgument(maxTargets > 0, "The maximum target count must be positive.");
        checkArgument(maxOutputBytes > 0, "The maximum output size must be positive.");
        BucketingFunction bucketingFunction = createBucketingFunction(tableInfo);
        List<BucketRows> bucketTargets =
                groupByBucket(
                        kafkaPartitionId,
                        tableInfo,
                        flussPartitionRows,
                        flussPartitions,
                        bucketingFunction,
                        maxTargets);
        List<EncodedTarget> targets = new ArrayList<>(bucketTargets.size());
        long remainingBytes = maxOutputBytes;
        for (BucketRows bucketTarget : bucketTargets) {
            EncodedTarget target =
                    encodeFlussBucket(
                            tableInfo,
                            bucketTarget.flussPartition,
                            bucketTarget.flussBucketId,
                            bucketTarget.rows,
                            remainingBytes);
            targets.add(target);
            remainingBytes -= target.recordBytes().length;
            bucketTarget.rows.clear();
        }
        return targets;
    }

    /** Closes cached Arrow writers; shared memory resources remain owned by the caller. */
    @Override
    public void close() {
        arrowEncoder.close();
    }

    @Nullable
    private static KeyEncoder createBucketKeyEncoder(TableInfo tableInfo) {
        if (!tableInfo.hasBucketKey()) {
            return null;
        }
        DataLakeFormat lakeFormat = tableInfo.getTableConfig().getDataLakeFormat().orElse(null);
        return KeyEncoder.ofBucketKeyEncoder(
                tableInfo.getRowType(), tableInfo.getBucketKeys(), lakeFormat);
    }

    @Nullable
    private static BucketingFunction createBucketingFunction(TableInfo tableInfo) {
        if (!tableInfo.hasBucketKey()) {
            return null;
        }
        DataLakeFormat lakeFormat = tableInfo.getTableConfig().getDataLakeFormat().orElse(null);
        return BucketingFunction.of(lakeFormat);
    }

    private static List<BucketRows> groupByBucket(
            int kafkaPartitionId,
            TableInfo tableInfo,
            GroupedPartitionRows flussPartitionRows,
            Map<String, PartitionMetadata> flussPartitions,
            @Nullable BucketingFunction bucketingFunction,
            int maxTargets) {
        List<BucketRows> bucketTargets = new ArrayList<>(flussPartitionRows.rowsByName.size());
        for (Map.Entry<String, PartitionRows> entry : flussPartitionRows.rowsByName.entrySet()) {
            PartitionMetadata flussPartition = flussPartitions.get(entry.getKey());
            int bucketCount = flussPartition.getBucketCount();
            PartitionRows partitionRows = entry.getValue();
            if (bucketingFunction == null) {
                checkTargetCount(bucketTargets.size() + 1L, maxTargets);
                int flussBucketId = kafkaPartitionId % bucketCount;
                bucketTargets.add(
                        new BucketRows(flussPartition, flussBucketId, partitionRows.rows));
                continue;
            }
            checkArgument(
                    partitionRows.bucketKeys != null,
                    "Encoded bucket keys are required when bucket key routing is enabled.");
            Map<Integer, List<GenericRow>> rowsByBucket = new LinkedHashMap<>();
            for (int i = 0; i < partitionRows.rows.size(); i++) {
                int flussBucketId =
                        bucketId(
                                partitionRows.bucketKeys.get(i),
                                bucketCount,
                                tableInfo,
                                bucketingFunction);
                List<GenericRow> bucketRows = rowsByBucket.get(flussBucketId);
                if (bucketRows == null) {
                    checkTargetCount(bucketTargets.size() + rowsByBucket.size() + 1L, maxTargets);
                    bucketRows = new ArrayList<>();
                    rowsByBucket.put(flussBucketId, bucketRows);
                }
                bucketRows.add(partitionRows.rows.get(i));
            }
            partitionRows.clear();
            for (Map.Entry<Integer, List<GenericRow>> bucketEntry : rowsByBucket.entrySet()) {
                bucketTargets.add(
                        new BucketRows(
                                flussPartition, bucketEntry.getKey(), bucketEntry.getValue()));
            }
        }
        return bucketTargets;
    }

    private static byte[] encodeBucketKey(
            GenericRow row, TableInfo table, KeyEncoder bucketKeyEncoder) {
        try {
            byte[] encodedKey = bucketKeyEncoder.encodeKey(row);
            checkArgument(
                    encodedKey != null && encodedKey.length > 0,
                    "Encoded bucket key must not be empty.");
            return encodedKey;
        } catch (RuntimeException failure) {
            throw new KafkaRecordEncodingException(
                    "Invalid bucket key fields for "
                            + table.getTablePath()
                            + ": "
                            + failure.getMessage(),
                    failure);
        }
    }

    private static int bucketId(
            byte[] encodedBucketKey,
            int bucketCount,
            TableInfo table,
            BucketingFunction bucketingFunction) {
        try {
            int bucketId = bucketingFunction.bucketing(encodedBucketKey, bucketCount);
            checkArgument(
                    bucketId >= 0 && bucketId < bucketCount,
                    "Invalid bucket ID %s for bucket count %s.",
                    bucketId,
                    bucketCount);
            return bucketId;
        } catch (RuntimeException failure) {
            throw new KafkaRecordEncodingException(
                    "Invalid bucket key fields for "
                            + table.getTablePath()
                            + ": "
                            + failure.getMessage(),
                    failure);
        }
    }

    private EncodedTarget encodeFlussBucket(
            TableInfo table,
            PartitionMetadata flussPartition,
            int flussBucketId,
            List<GenericRow> rows,
            long remainingBytes)
            throws Exception {
        TableBucket flussBucket =
                new TableBucket(table.getTableId(), flussPartition.getPartitionId(), flussBucketId);
        try (EncodedRecords encoded = arrowEncoder.encodeRows(rows, table, remainingBytes)) {
            MemoryLogRecords records = encoded.records();
            if (records.sizeInBytes() > remainingBytes) {
                throw new RecordTooLargeException(
                        "Partitioned Kafka output exceeds the configured byte limit.");
            }
            byte[] recordBytes = new byte[records.sizeInBytes()];
            records.getMemorySegment().get(records.getPosition(), recordBytes);
            return new EncodedTarget(
                    flussPartition.getPartitionName(),
                    flussBucket,
                    flussPartition.getBucketCount(),
                    recordBytes);
        }
    }

    private static String flussPartitionName(
            GenericRow row, TableInfo table, RowPartitionGetter getter) {
        try {
            ResolvedPartitionSpec spec = getter.getResolvedPartitionSpec(row);
            checkArgument(
                    !spec.getPartitionValues().contains(HISTORICAL_PARTITION_VALUE),
                    "Partition value '%s' is reserved for historical writes.",
                    HISTORICAL_PARTITION_VALUE);
            PartitionSpec partitionSpec = spec.toPartitionSpec();
            PartitionUtils.validatePartitionSpec(
                    table.getTablePath(), table.getPartitionKeys(), partitionSpec, false);
            return spec.getPartitionName();
        } catch (RuntimeException failure) {
            throw new KafkaRecordEncodingException(
                    "Invalid partition fields for "
                            + table.getTablePath()
                            + ": "
                            + failure.getMessage(),
                    failure);
        }
    }

    private static void checkTargetCount(long actual, int limit) {
        if (actual > limit) {
            throw new RecordTooLargeException(
                    "Partitioned Kafka input exceeds " + limit + " physical write targets.");
        }
    }

    private static final class PartitionRows {
        private final List<GenericRow> rows = new ArrayList<>();
        private final @Nullable List<byte[]> bucketKeys;

        private PartitionRows(boolean trackBucketKeys) {
            this.bucketKeys = trackBucketKeys ? new ArrayList<>() : null;
        }

        private void add(GenericRow row, @Nullable byte[] encodedBucketKey) {
            rows.add(row);
            if (bucketKeys != null) {
                bucketKeys.add(encodedBucketKey);
            }
        }

        private void clear() {
            rows.clear();
            if (bucketKeys != null) {
                bucketKeys.clear();
            }
        }
    }

    private static final class BucketRows {
        private final PartitionMetadata flussPartition;
        private final int flussBucketId;
        private final List<GenericRow> rows;

        private BucketRows(
                PartitionMetadata flussPartition, int flussBucketId, List<GenericRow> rows) {
            this.flussPartition = flussPartition;
            this.flussBucketId = flussBucketId;
            this.rows = rows;
        }
    }

    /**
     * Decoded rows for a single call to {@link KafkaPartitionedRecordConverter#encodePartitions}.
     */
    public static final class GroupedPartitionRows {
        private final Map<String, PartitionRows> rowsByName;

        private GroupedPartitionRows(Map<String, PartitionRows> rowsByName) {
            this.rowsByName = rowsByName;
        }

        /** Returns the distinct Fluss partition names in input order. */
        public Set<String> flussPartitionNames() {
            return Collections.unmodifiableSet(rowsByName.keySet());
        }
    }

    /** An encoded physical destination and its owned WAL bytes. */
    public static final class EncodedTarget {
        private final String flussPartitionName;
        private final TableBucket flussBucket;
        private final int flussBucketCount;
        private final byte[] recordBytes;

        private EncodedTarget(
                String flussPartitionName,
                TableBucket flussBucket,
                int flussBucketCount,
                byte[] recordBytes) {
            this.flussPartitionName = flussPartitionName;
            this.flussBucket = flussBucket;
            this.flussBucketCount = flussBucketCount;
            this.recordBytes = recordBytes;
        }

        /** Returns the Fluss partition name used to resolve routing metadata. */
        public String flussPartitionName() {
            return flussPartitionName;
        }

        /** Returns the pinned table, Fluss partition and Fluss bucket identity. */
        public TableBucket flussBucket() {
            return flussBucket;
        }

        /** Returns the actual Fluss partition bucket count used when selecting the bucket. */
        public int flussBucketCount() {
            return flussBucketCount;
        }

        /**
         * Returns the owned Arrow WAL bytes for forwarding. Callers must treat them as read-only.
         */
        public byte[] recordBytes() {
            return recordBytes;
        }
    }
}
