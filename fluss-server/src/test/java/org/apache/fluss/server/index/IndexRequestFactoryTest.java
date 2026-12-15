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

package org.apache.fluss.server.index;

import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.rpc.messages.PbPutIndexReqForBucket;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.shaded.netty4.io.netty.buffer.Unpooled;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.rpc.protocol.MessageCodec.REQUEST_HEADER_LENGTH;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.createWindow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Checks incremental framing against the generated serializer, including nested length prefixes.
 */
class IndexRequestFactoryTest {
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testFramedSize(boolean partitioned) {
        long size = IndexRequestFactory.baseFramedBytes(16384, 128, 30000);
        List<IndexBatch> batches = new ArrayList<>();
        for (int length : new int[] {1, 114, 115, 127, 128, 16383, 16384}) {
            int position = batches.size();
            TableBucket source =
                    new TableBucket(128L, partitioned ? 16384L + position : null, 63 + position);
            IndexReplicationWindow window =
                    createWindow(source, 16384 + position, (owner, bytes) -> {});
            IndexBatch batch = batch(127 + position, length, window);
            batches.add(batch);
            size += IndexRequestFactory.bucketWireBytes(batch);
            PutIndexRequest request = IndexRequestFactory.build(16384, batches, 30000);
            assertThat(IndexRequestFactory.exceedsFrameLimit(size, size)).isFalse();
            assertThat(IndexRequestFactory.exceedsFrameLimit(size, size - 1)).isTrue();
            for (int entry = 0; entry <= position; entry++) {
                PbPutIndexReqForBucket bucket = request.getBucketsReqAt(entry);
                assertThat(bucket.getIndexBucketId()).isEqualTo(127 + entry);
                assertThat(bucket.getSourceBucketId()).isEqualTo(63 + entry);
                assertThat(bucket.getWindowEndOffset()).isEqualTo(16384 + entry);
                assertThat(bucket.hasSourcePartitionId()).isEqualTo(partitioned);
                if (partitioned) {
                    assertThat(bucket.getSourcePartitionId()).isEqualTo(16384 + entry);
                }
            }
            ByteBuf bytes = Unpooled.buffer();
            try {
                request.writeTo(bytes);
                assertThat(size)
                        .isEqualTo(bytes.readableBytes() + REQUEST_HEADER_LENGTH + Integer.BYTES);
            } finally {
                bytes.release();
            }
        }
    }

    @Test
    void testInvalidSources() {
        List<IndexBatch> batches = new ArrayList<>();
        assertThatThrownBy(() -> IndexRequestFactory.build(3, batches, 10))
                .isInstanceOf(IllegalArgumentException.class);
        for (int table = 1; table <= 2; table++) {
            IndexReplicationWindow window =
                    createWindow(new TableBucket((long) table, 0), 1, (owner, bytes) -> {});
            batches.add(batch(table, 1, window));
        }
        assertThatThrownBy(() -> IndexRequestFactory.build(3, batches, 10))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private IndexBatch batch(int bucket, int size, IndexReplicationWindow window) {
        MemorySegmentBytesView records =
                new MemorySegmentBytesView(MemorySegment.allocateHeapMemory(size), 0, size);
        return new IndexBatch(new TableBucket(16384L, bucket), records, size, window);
    }
}
