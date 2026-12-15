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

import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordBatchBuilder;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.server.entity.PutIndexDataForBucket;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.utils.BytesUtils;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;

import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.indexBatch;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.indexKey;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.indexTableDescriptor;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.putIndexRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toPutIndexDataForBuckets;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Target validation for {@link IndexReplicationApplier}. */
public class IndexReplicationApplierTest {
    private static final TableBucket TARGET = new TableBucket(2L, 0);
    private static final long OWNER = 1L;

    @Test
    void testDuplicateIndexBucket() throws Exception {
        PutIndexRequest request =
                putIndexRequest(OWNER, TARGET.getTableId(), 1, indexBatch(null, null));
        request.addBucketsReq().setIndexBucketId(0);
        assertThatThrownBy(() -> toPutIndexDataForBuckets(request))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("Duplicate index bucket");
    }

    @Test
    void testTruncatedBatchHeader() {
        byte[] records = new byte[DefaultKvRecordBatch.RECORD_BATCH_HEADER_SIZE - 1];
        PutIndexRequest request = putIndexRequest(OWNER, TARGET.getTableId(), 1, records);
        assertThatThrownBy(() -> toPutIndexDataForBuckets(request))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("shorter than the header size");
    }

    @Test
    void testWindowValidation() throws Exception {
        IndexReplicationApplier applier =
                new IndexReplicationApplier(index(false), Optional::empty);
        byte[] empty = indexBatch(null, null);
        KvRecordBatch records = DefaultKvRecordBatch.pointToByteBuffer(ByteBuffer.wrap(empty));
        for (PutIndexDataForBucket invalid :
                Arrays.asList(
                        new PutIndexDataForBucket(TARGET, OWNER + 1, null, 0, 1, records),
                        new PutIndexDataForBucket(TARGET, OWNER, null, -1, 1, records),
                        data(1L, 1, empty),
                        data(null, -1, empty))) {
            assertThatThrownBy(() -> applier.validate(invalid))
                    .isInstanceOf(InvalidRequestException.class);
        }
        assertThat(applier.validate(data(null, 1, empty))).isTrue();
    }

    @Test
    void testBatchHeaderValidation() throws Exception {
        IndexReplicationApplier applier =
                new IndexReplicationApplier(index(false), Optional::empty);
        int schemaId = IndexTableInfo.INDEX_SCHEMA_ID;
        for (byte[] invalid :
                Arrays.asList(
                        emptyBatch(schemaId, 1L, NO_BATCH_SEQUENCE),
                        emptyBatch(schemaId, NO_WRITER_ID, 0),
                        emptyBatch(schemaId + 1, NO_WRITER_ID, NO_BATCH_SEQUENCE))) {
            assertThatThrownBy(() -> applier.validate(data(null, 1, invalid)))
                    .isInstanceOf(InvalidRequestException.class);
        }
    }

    @Test
    void testPartitionValidationAndTombstones() throws Exception {
        IndexTableInfo tagged = index(true);
        PartitionTombstone deleted = PartitionTombstone.EMPTY.withDeletedPartition(7L);
        IndexReplicationApplier applier =
                new IndexReplicationApplier(tagged, () -> Optional.of(deleted));
        IndexReplicationApplier unknown = new IndexReplicationApplier(tagged, Optional::empty);
        byte[] empty = indexBatch(null, null);
        PutIndexDataForBucket dropped = data(7L, 1, empty);
        assertThatThrownBy(() -> unknown.validate(dropped))
                .isInstanceOf(LeaderNotAvailableException.class);
        assertThat(applier.validate(dropped)).isFalse();
        for (PutIndexDataForBucket invalid :
                Arrays.asList(data(7L, -1, empty), data(null, 1, empty), data(-1L, 1, empty))) {
            assertThatThrownBy(() -> applier.validate(invalid))
                    .isInstanceOf(InvalidRequestException.class);
        }
        BinaryRow row = compactedRow(tagged.getRowType(), new Object[] {null, 8L, 1, "p"});
        byte[] key = indexKey(tagged, row);
        assertThat(applier.validate(data(8L, 1, indexBatch(key, row)))).isTrue();
    }

    private static byte[] emptyBatch(int schemaId, long writerId, int batchSequence)
            throws Exception {
        try (KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        schemaId, 1024, new UnmanagedPagedOutputView(1024), KvFormat.COMPACTED)) {
            builder.setWriterState(writerId, batchSequence);
            return BytesUtils.toArray(builder.build().getByteBuf().nioBuffer());
        }
    }

    private static IndexTableInfo index(boolean partitioned) {
        TableInfo owner =
                TableInfo.of(
                        TablePath.of("db", "orders"),
                        OWNER,
                        1,
                        indexTableDescriptor(partitioned, 1).withReplicationFactor(1),
                        "file:///orders",
                        0,
                        0);
        return IndexTableInfo.derive(
                owner,
                owner.getSchema().getIndexes().get(0),
                TARGET.getTableId(),
                1,
                Collections.emptyMap(),
                null);
    }

    private static PutIndexDataForBucket data(@Nullable Long partition, long offset, byte[] bytes) {
        return new PutIndexDataForBucket(
                TARGET,
                OWNER,
                partition,
                0,
                offset,
                DefaultKvRecordBatch.pointToByteBuffer(ByteBuffer.wrap(bytes)));
    }
}
