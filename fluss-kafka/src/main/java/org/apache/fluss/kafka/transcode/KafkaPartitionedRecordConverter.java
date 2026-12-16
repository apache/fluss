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
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.format.KafkaFormatFactoryRegistry;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.RowPartitionGetter;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.utils.PartitionUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;

import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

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
                        tableInfo, () -> new KafkaTopicWritePlan(tableInfo, formats));
        long ingestionTime = System.currentTimeMillis();
        RowPartitionGetter flussPartitionGetter = checkNotNull(plan.flussPartitionGetter());
        Map<String, List<GenericRow>> flussPartitionRows = new LinkedHashMap<>();
        for (Record record : records) {
            GenericRow row = plan.rowAssembler().assemble(record, kafkaPartitionId, ingestionTime);
            String flussPartitionName = flussPartitionName(row, tableInfo, flussPartitionGetter);
            flussPartitionRows
                    .computeIfAbsent(flussPartitionName, ignored -> new ArrayList<>())
                    .add(row);
            // One Kafka ingress partition maps to one Fluss bucket per physical Fluss partition.
            checkTargetCount(flussPartitionRows.size(), maxTargets);
        }
        return new GroupedPartitionRows(flussPartitionRows);
    }

    /**
     * Consumes one group and returns its owned Arrow WAL bytes. The pooled pages are released
     * before the caller starts encoding the next group.
     */
    public byte[] encodePartition(
            TableInfo table,
            GroupedPartitionRows flussPartitionRows,
            String flussPartitionName,
            long remainingBytes)
            throws Exception {
        List<GenericRow> rows = flussPartitionRows.rowsByName.remove(flussPartitionName);
        checkArgument(rows != null, "Unknown or already encoded partition: %s", flussPartitionName);
        try (EncodedRecords encoded = arrowEncoder.encodeRows(rows, table, remainingBytes)) {
            MemoryLogRecords records = encoded.records();
            if (records.sizeInBytes() > remainingBytes) {
                throw new RecordTooLargeException(
                        "Partitioned Kafka output exceeds the configured byte limit.");
            }
            byte[] recordBytes = new byte[records.sizeInBytes()];
            records.getMemorySegment().get(records.getPosition(), recordBytes);
            return recordBytes;
        }
    }

    /** Closes cached Arrow writers. The shared memory resources remain owned by the caller. */
    @Override
    public void close() {
        arrowEncoder.close();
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

    /** Decoded rows grouped by Fluss partition, consumed one group at a time. */
    public static final class GroupedPartitionRows {
        private final Map<String, List<GenericRow>> rowsByName;

        private GroupedPartitionRows(Map<String, List<GenericRow>> rowsByName) {
            this.rowsByName = rowsByName;
        }

        /** Returns the remaining Fluss partition names in input order. */
        public Set<String> flussPartitionNames() {
            return Collections.unmodifiableSet(rowsByName.keySet());
        }
    }
}
