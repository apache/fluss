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
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.RecordHeader;
import org.apache.fluss.kafka.format.KafkaFormatFactoryRegistry;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.metadata.KafkaTableSchema;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.RowPartitionGetter;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.PartitionUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.function.Function;

import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Prepares independently owned Arrow batches for one partitioned Kafka input. */
@Internal
@ThreadSafe
public final class KafkaPartitionedLogEncoder implements AutoCloseable {
    private final KafkaFormatFactoryRegistry formats = new KafkaFormatFactoryRegistry();
    private final KafkaCompiledWritePlanCache writePlanCache = new KafkaCompiledWritePlanCache();
    private final ArrowKafkaRecordTranscoder arrowEncoder;

    /** Creates an encoder using shared memory resources owned and closed by the caller. */
    public KafkaPartitionedLogEncoder(
            BufferAllocator arrowBufferAllocator, LazyMemorySegmentPool memorySegmentPool) {
        arrowEncoder = new ArrowKafkaRecordTranscoder(arrowBufferAllocator, memorySegmentPool);
    }

    /**
     * Decodes each record once, resolves all partitions together, and prepares every destination.
     *
     * <p>No target is returned until all records and routes have been validated and all batches
     * have been encoded. On failure this method releases every completed batch. On success the
     * caller owns all returned targets and must close them after their native writes finish.
     * Borrowed record data is accessed only during this call; the resolver may block, so callers
     * must run this method outside network event loops and keep the input alive until it returns.
     * The decoded-byte limit uses schema and payload estimates for admission; it is not an exact
     * measurement or hard limit of JVM object allocation.
     */
    public List<EncodedTarget> encode(
            int kafkaPartitionId,
            List<Record> records,
            TableInfo tableInfo,
            Function<Collection<String>, Map<String, PartitionMetadata>> partitionResolver,
            int maxTargets,
            long maxOutputBytes,
            long maxDecodedBytes)
            throws Exception {
        checkArgument(
                kafkaPartitionId >= 0 && kafkaPartitionId < tableInfo.getNumBuckets(),
                "Kafka partition ID is outside the table bucket range.");
        checkArgument(!records.isEmpty(), "Cannot encode an empty Kafka partition.");
        checkArgument(tableInfo.isPartitioned(), "The table must be partitioned.");
        checkArgument(maxTargets > 0, "The maximum target count must be positive.");
        checkArgument(maxOutputBytes > 0, "The maximum output size must be positive.");
        checkArgument(maxDecodedBytes > 0, "The maximum decoded size must be positive.");
        checkArgument(
                tableInfo.getSchemaId() <= Short.MAX_VALUE,
                "schemaId shouldn't be greater than the max value of short: %s",
                Short.MAX_VALUE);
        checkNotNull(partitionResolver);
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
        Map<String, List<GenericRow>> partitionRows = new LinkedHashMap<>();
        long rowOverhead = estimatedSchemaBytes(tableInfo.getRowType());
        long decodedBytes = 0;
        for (Record record : records) {
            long estimatedBytes = Math.addExact(rowOverhead, estimatedPayloadBytes(record));
            if (estimatedBytes > maxDecodedBytes - decodedBytes) {
                throw new RecordTooLargeException(
                        "Estimated decoded Kafka rows exceed " + maxDecodedBytes + " bytes.");
            }
            decodedBytes += estimatedBytes;
            GenericRow row = plan.rowAssembler().assemble(record, kafkaPartitionId, ingestionTime);
            String name = partitionName(row, tableInfo, partitionGetter);
            partitionRows.computeIfAbsent(name, ignored -> new ArrayList<>()).add(row);
            // Each partition needs at least one target. Bound the metadata lookup as well.
            checkTargetCount(partitionRows.size(), maxTargets);
        }
        Map<String, PartitionMetadata> partitions =
                checkNotNull(
                        partitionResolver.apply(
                                Collections.unmodifiableCollection(
                                        new ArrayList<>(partitionRows.keySet()))));
        for (String name : partitionRows.keySet()) {
            validatePartition(tableInfo, name, partitions.get(name));
        }
        List<EncodedTarget> targets = new ArrayList<>(partitionRows.size());
        boolean ownershipTransferred = false;
        try {
            long outputBytes = 0;
            for (Map.Entry<String, List<GenericRow>> entry : partitionRows.entrySet()) {
                PartitionMetadata partition = partitions.get(entry.getKey());
                Map<Integer, List<GenericRow>> rowsByBucket =
                        groupRowsByBucket(
                                entry.getValue(), kafkaPartitionId, partition.getBucketCount());
                checkTargetCount((long) targets.size() + rowsByBucket.size(), maxTargets);
                for (Map.Entry<Integer, List<GenericRow>> bucket : rowsByBucket.entrySet()) {
                    EncodedTarget target =
                            encodeBucket(tableInfo, partition, bucket.getKey(), bucket.getValue());
                    targets.add(target);
                    int encodedBytes = target.encodedRecords().records().sizeInBytes();
                    if (encodedBytes > maxOutputBytes - outputBytes) {
                        throw new RecordTooLargeException(
                                "Partitioned Kafka output exceeds " + maxOutputBytes + " bytes.");
                    }
                    outputBytes += encodedBytes;
                }
                entry.getValue().clear();
            }
            ownershipTransferred = true;
            return targets;
        } finally {
            if (!ownershipTransferred) {
                IOUtils.closeAllQuietly(targets);
            }
        }
    }

    /** Closes cached Arrow writers; shared memory resources remain owned by the caller. */
    @Override
    public void close() {
        arrowEncoder.close();
    }

    private static Map<Integer, List<GenericRow>> groupRowsByBucket(
            List<GenericRow> rows, int kafkaPartitionId, int partitionBucketCount) {
        return Collections.singletonMap(kafkaPartitionId % partitionBucketCount, rows);
    }

    private EncodedTarget encodeBucket(
            TableInfo table, PartitionMetadata partition, int bucketId, List<GenericRow> rows)
            throws Exception {
        TableBucket target =
                new TableBucket(table.getTableId(), partition.getPartitionId(), bucketId);
        OptionalInt leader = leaderId(partition, bucketId);
        return new EncodedTarget(
                partition.getPartitionName(),
                target,
                partition.getBucketCount(),
                leader,
                arrowEncoder.encodeRows(rows, table));
    }

    private static String partitionName(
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

    private static void validatePartition(
            TableInfo table, String name, PartitionMetadata partition) {
        if (partition == null) {
            throw new PartitionNotExistException(
                    "Fluss partition '" + name + "' does not exist; create it before writing.");
        }
        if (partition.getTableId() != table.getTableId()
                || partition.getPartitionId() < 0
                || !partition.getPartitionName().equals(name)) {
            throw new UnknownTableOrBucketException(
                    "Partition metadata does not match the requested table and partition.");
        }
        if (partition.getBucketCount() == null || partition.getBucketCount() <= 0) {
            throw new LeaderNotAvailableException(
                    "The actual bucket count for partition '" + name + "' is unavailable.");
        }
    }

    private static OptionalInt leaderId(PartitionMetadata partition, int bucketId) {
        for (BucketMetadata bucket : partition.getBucketMetadataList()) {
            if (bucket.getBucketId() == bucketId) {
                return bucket.getLeaderId();
            }
        }
        return OptionalInt.empty();
    }

    private static void checkTargetCount(long actual, int limit) {
        if (actual > limit) {
            throw new RecordTooLargeException(
                    "Partitioned Kafka input exceeds " + limit + " physical write targets.");
        }
    }

    private static long estimatedSchemaBytes(DataType type) {
        // Count schema slots even for absent JSON fields: small inputs can otherwise create very
        // wide GenericRow arrays. Nested container cardinality is estimated from payload bytes.
        long bytes = type instanceof RowType ? 64L + 8L * ((RowType) type).getFieldCount() : 64L;
        for (DataType child : type.getChildren()) {
            bytes = Math.addExact(bytes, estimatedSchemaBytes(child));
        }
        return bytes;
    }

    private static long estimatedPayloadBytes(Record record) {
        long bytes = record.key() == null ? 0 : record.key().remaining();
        bytes = Math.addExact(bytes, record.value() == null ? 0 : record.value().remaining());
        for (RecordHeader header : record.headers()) {
            bytes = Math.addExact(bytes, 64L + 2L * header.name().length());
            bytes = Math.addExact(bytes, header.value() == null ? 0 : header.value().length);
        }
        // Include decoded strings, collection entries and temporary decoder objects in addition
        // to their encoded bytes. This deliberately remains a conservative admission estimate.
        return Math.multiplyExact(bytes, 8L);
    }

    /** An encoded physical destination with the routing snapshot used to prepare its records. */
    public static final class EncodedTarget implements AutoCloseable {
        private final String partitionName;
        private final TableBucket tableBucket;
        private final int routingBucketCount;
        private final OptionalInt leaderId;
        private final EncodedRecords encodedRecords;

        private EncodedTarget(
                String partitionName,
                TableBucket tableBucket,
                int routingBucketCount,
                OptionalInt leaderId,
                EncodedRecords encodedRecords) {
            this.partitionName = partitionName;
            this.tableBucket = tableBucket;
            this.routingBucketCount = routingBucketCount;
            this.leaderId = leaderId;
            this.encodedRecords = encodedRecords;
        }

        /** Returns the physical partition name used to refresh the leader on retry. */
        public String partitionName() {
            return partitionName;
        }

        /** Returns the pinned table, partition and bucket identity. */
        public TableBucket tableBucket() {
            return tableBucket;
        }

        /** Returns the actual partition bucket count used when selecting the bucket. */
        public int routingBucketCount() {
            return routingBucketCount;
        }

        /** Returns the snapshot's leader ID, or empty when routing needs to be refreshed. */
        public OptionalInt leaderId() {
            return leaderId;
        }

        /** Resolves the same physical bucket in a fresh partition snapshot. */
        public OptionalInt refreshedLeader(@Nullable PartitionMetadata partition) {
            if (partition == null
                    || partition.getTableId() != tableBucket.getTableId()
                    || partition.getPartitionId() != tableBucket.getPartitionId()
                    || !partitionName.equals(partition.getPartitionName())) {
                throw new UnknownTableOrBucketException(
                        "Kafka partition was removed or recreated: " + partitionName);
            }
            if (partition.getBucketCount() == null) {
                throw new LeaderNotAvailableException(
                        "The actual bucket count for partition '"
                                + partitionName
                                + "' is unavailable.");
            }
            if (partition.getBucketCount() != routingBucketCount) {
                throw new UnknownTableOrBucketException(
                        "Bucket distribution changed for partition " + partitionName);
            }
            return KafkaPartitionedLogEncoder.leaderId(partition, tableBucket.getBucket());
        }

        /** Returns the owned records, valid until this target is closed. */
        public EncodedRecords encodedRecords() {
            return encodedRecords;
        }

        /** Returns this target's pooled memory at most once after its write finishes. */
        @Override
        public void close() {
            encodedRecords.close();
        }
    }
}
