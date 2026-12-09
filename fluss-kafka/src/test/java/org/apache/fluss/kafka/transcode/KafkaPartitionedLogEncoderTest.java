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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TimestampType;
import org.apache.fluss.kafka.transcode.KafkaPartitionedLogEncoder.EncodedTarget;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocatorUtil;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.IOUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests partitioned batch preparation failures and pooled memory ownership. */
class KafkaPartitionedLogEncoderTest {
    private final BufferAllocator allocator = BufferAllocatorUtil.createBufferAllocator(null);
    private final LazyMemorySegmentPool memoryPool =
            LazyMemorySegmentPool.createServerBufferPool(new Configuration());
    private final KafkaPartitionedLogEncoder encoder =
            new KafkaPartitionedLogEncoder(allocator, memoryPool);
    private final TableInfo table =
            TableInfo.of(
                    TablePath.of("fluss", "partitioned"),
                    42,
                    1,
                    TableDescriptor.builder()
                            .schema(Schema.newBuilder().column("dt", DataTypes.STRING()).build())
                            .partitionedBy("dt")
                            .distributedBy(1)
                            .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                            .build(),
                    null,
                    1L,
                    1L);

    @AfterEach
    void closeEncoder() throws Exception {
        IOUtils.closeAll(encoder, allocator, memoryPool);
    }

    @Test
    void testTargetLimitCountsDistinctTableBuckets() throws Exception {
        List<EncodedTarget> targets =
                encode(2, Long.MAX_VALUE, Long.MAX_VALUE, record("a"), record("b"), record("a"));
        try {
            assertThat(targets)
                    .extracting(EncodedTarget::tableBucket)
                    .containsExactlyInAnyOrder(
                            new TableBucket(42, 101L, 0), new TableBucket(42, 102L, 0));
        } finally {
            IOUtils.closeAll(targets);
        }
    }

    @Test
    void testUnavailableActualBucketCountIsNotInferred() {
        PartitionMetadata partition =
                new PartitionMetadata(
                        42,
                        "a",
                        101,
                        Collections.singletonList(
                                new BucketMetadata(0, 1, 0, Collections.singletonList(1))),
                        null);
        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        0,
                                        Collections.singletonList(record("a")),
                                        table,
                                        names -> Collections.singletonMap("a", partition),
                                        1,
                                        Long.MAX_VALUE,
                                        Long.MAX_VALUE))
                .isInstanceOf(LeaderNotAvailableException.class)
                .hasMessageContaining("actual bucket count");
    }

    @ParameterizedTest
    @CsvSource({"1,1048576,physical write targets", "2,300,Estimated decoded Kafka rows"})
    void testPreparationLimitsRejectBatch(int maxTargets, long maxDecodedBytes, String reason) {
        assertThatThrownBy(
                        () ->
                                encode(
                                        maxTargets,
                                        Long.MAX_VALUE,
                                        maxDecodedBytes,
                                        record("a"),
                                        record("b")))
                .isInstanceOf(RecordTooLargeException.class)
                .hasMessageContaining(reason);
        assertThat(memoryPool.usedPages()).isZero();
    }

    @Test
    void testOutputLimitReleasesAlreadyEncodedBatches() throws Exception {
        long oneBatchSize;
        try (EncodedTarget target = encode(1, Long.MAX_VALUE, Long.MAX_VALUE, record("a")).get(0)) {
            oneBatchSize = target.encodedRecords().records().sizeInBytes();
        }
        assertThatThrownBy(() -> encode(2, oneBatchSize, Long.MAX_VALUE, record("a"), record("b")))
                .isInstanceOf(RecordTooLargeException.class)
                .hasMessageContaining("output exceeds");
        assertThat(memoryPool.usedPages()).isZero();
    }

    private List<EncodedTarget> encode(
            int maxTargets, long maxOutputBytes, long maxDecodedBytes, Record... records)
            throws Exception {
        Map<String, PartitionMetadata> partitions = new HashMap<>();
        partitions.put("a", new PartitionMetadata(42, "a", 101, Collections.emptyList(), 1));
        partitions.put("b", new PartitionMetadata(42, "b", 102, Collections.emptyList(), 1));
        return encoder.encode(
                0,
                Arrays.asList(records),
                table,
                names -> partitions,
                maxTargets,
                maxOutputBytes,
                maxDecodedBytes);
    }

    private static Record record(String partition) {
        return new Record(
                Record.NO_TIMESTAMP,
                TimestampType.UNKNOWN,
                null,
                ByteBuffer.wrap(
                        ("{\"dt\":\"" + partition + "\"}").getBytes(StandardCharsets.UTF_8)),
                Collections.emptyList());
    }
}
