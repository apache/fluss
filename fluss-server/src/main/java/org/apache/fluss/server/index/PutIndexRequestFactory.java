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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.rpc.messages.PbPutIndexReqForBucket;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.utils.ProtoCodecUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static org.apache.fluss.rpc.protocol.MessageCodec.REQUEST_HEADER_LENGTH;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Shares the wire fields between request construction and incremental sizing. */
@Internal
final class PutIndexRequestFactory {
    /** Field number of PutIndexRequest.buckets_req in FlussApi.proto. */
    private static final int PUT_INDEX_BUCKETS_REQ_FIELD_NUMBER = 4;

    private static final int BUCKETS_REQ_TAG_BYTES =
            ProtoCodecUtils.computeVarIntSize(
                    (PUT_INDEX_BUCKETS_REQ_FIELD_NUMBER << ProtoCodecUtils.TAG_TYPE_BITS)
                            | ProtoCodecUtils.WIRETYPE_LENGTH_DELIMITED);

    private PutIndexRequestFactory() {}

    /** Emits each complete request group synchronously, transferring ownership of its list. */
    static void splitBySize(
            List<IndexBatch> batches,
            long requestTimeoutMs,
            long targetRequestBytes,
            long maxTransportRequestBytes,
            Consumer<List<IndexBatch>> send) {
        IndexBatch first = batches.get(0);
        long emptyFrameBytes =
                emptyRequestFrameBytes(
                        first.targetBucket.getTableId(),
                        first.window.sourceBucket.getTableId(),
                        requestTimeoutMs);
        long framedBytes = emptyFrameBytes;
        long payloadBytes = 0;
        List<IndexBatch> requestBatches = new ArrayList<>();
        for (IndexBatch batch : batches) {
            long bucketFieldBytes = bucketFieldBytes(batch);
            long batchPayloadBytes = batch.records.getBytesLength();
            if (!requestBatches.isEmpty()
                    && (payloadBytes + batchPayloadBytes > targetRequestBytes
                            || exceedsFrameLimit(
                                    framedBytes + bucketFieldBytes, maxTransportRequestBytes))) {
                send.accept(requestBatches);
                requestBatches = new ArrayList<>();
                framedBytes = emptyFrameBytes;
                payloadBytes = 0;
            }
            requestBatches.add(batch);
            framedBytes += bucketFieldBytes;
            payloadBytes += batchPayloadBytes;
        }
        send.accept(requestBatches);
    }

    static PutIndexRequest build(
            long indexTableId, List<IndexBatch> batches, long requestTimeoutMs) {
        checkArgument(!batches.isEmpty(), "Missing PutIndex batches");
        long mainTableId = batches.get(0).window.sourceBucket.getTableId();
        PutIndexRequest request = newEmptyRequest(indexTableId, mainTableId, requestTimeoutMs);
        for (IndexBatch batch : batches) {
            checkArgument(
                    mainTableId == batch.window.sourceBucket.getTableId(),
                    "Cannot mix main tables");
            fillBucketRequest(request.addBucketsReq(), batch);
        }
        return request;
    }

    private static PutIndexRequest newEmptyRequest(
            long indexTableId, long mainTableId, long timeoutMs) {
        return new PutIndexRequest()
                .setIndexTableId(indexTableId)
                .setMainTableId(mainTableId)
                .setTimeoutMs(Math.toIntExact(timeoutMs));
    }

    private static void fillBucketRequest(PbPutIndexReqForBucket request, IndexBatch batch) {
        request.setIndexBucketId(batch.targetBucket.getBucket())
                .setSourceBucketId(batch.window.sourceBucket.getBucket())
                .setWindowEndOffset(batch.window.windowEndOffset)
                .setRecordsBytesView(batch.records);
        Long partition = batch.window.sourceBucket.getPartitionId();
        if (partition != null) {
            request.setSourcePartitionId(partition);
        }
    }

    static long emptyRequestFrameBytes(long indexTableId, long mainTableId, long requestTimeoutMs) {
        return (long) newEmptyRequest(indexTableId, mainTableId, requestTimeoutMs).totalSize()
                + REQUEST_HEADER_LENGTH
                + Integer.BYTES;
    }

    static long bucketFieldBytes(IndexBatch batch) {
        PbPutIndexReqForBucket bucket = new PbPutIndexReqForBucket();
        fillBucketRequest(bucket, batch);
        int size = bucket.totalSize();
        return BUCKETS_REQ_TAG_BYTES
                + ProtoCodecUtils.computeVarIntSize(size)
                + Integer.toUnsignedLong(size);
    }

    static boolean exceedsFrameLimit(long framedBytes, long maxTransportRequestBytes) {
        return framedBytes > Math.min(Integer.MAX_VALUE, maxTransportRequestBytes);
    }
}
