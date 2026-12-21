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

package org.apache.fluss.rpc.util;

import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.remote.RemoteLogFetchInfo;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.messages.CreateTableRequest;
import org.apache.fluss.rpc.messages.LookupRequest;
import org.apache.fluss.rpc.messages.PbAclFilter;
import org.apache.fluss.rpc.messages.PbAclInfo;
import org.apache.fluss.rpc.messages.PbFetchLogRespForBucket;
import org.apache.fluss.rpc.messages.PbKeyValue;
import org.apache.fluss.rpc.messages.PbPartitionSpec;
import org.apache.fluss.rpc.messages.PbPutKvReqForBucket;
import org.apache.fluss.rpc.messages.PbRemoteLogFetchInfo;
import org.apache.fluss.rpc.messages.PbRemoteLogSegment;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.security.acl.AccessControlEntry;
import org.apache.fluss.security.acl.AccessControlEntryFilter;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.PermissionType;
import org.apache.fluss.security.acl.Resource;
import org.apache.fluss.security.acl.ResourceFilter;
import org.apache.fluss.security.acl.ResourceType;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Utils for making rpc request/response from inner object or convert inner class to rpc
 * request/response for client and server.
 */
public class CommonRpcMessageUtils {

    /**
     * Returns whether the request declares secondary indexes, leaving malformed JSON to the server.
     */
    public static boolean hasSecondaryIndexes(CreateTableRequest request) {
        if (!request.hasTableJson()) {
            return false;
        }
        try {
            TableDescriptor tableDescriptor = TableDescriptor.fromJsonBytes(request.getTableJson());
            return !tableDescriptor.getSchema().getIndexes().isEmpty();
        } catch (RuntimeException ignored) {
            return false;
        }
    }

    /**
     * Returns whether the lookup request is for historical partition lookup.
     *
     * <p>Normal and historical lookup buckets cannot be mixed in the same request, so the first
     * bucket determines the request type.
     */
    public static boolean hasHistoricalLookup(LookupRequest lookupRequest) {
        return lookupRequest.getBucketsReqsCount() > 0
                && lookupRequest.getBucketsReqAt(0).hasOriginalPartitionName();
    }

    /**
     * Returns whether the put-KV request is for historical partition writes.
     *
     * <p>Normal and historical write buckets cannot be mixed in the same request, so the first
     * bucket determines the request type.
     */
    public static boolean hasHistoricalPut(PutKvRequest putKvRequest) {
        return putKvRequest.getBucketsReqsCount() > 0
                && putKvRequest.getBucketsReqAt(0).hasOriginalPartitionName();
    }

    /** Returns whether any batch in a put-KV request carries explicit mutation types. */
    public static boolean hasKvMutationType(PutKvRequest request) {
        int headerSize = DefaultKvRecordBatch.RECORD_BATCH_HEADER_SIZE;
        for (int i = 0; i < request.getBucketsReqsCount(); i++) {
            PbPutKvReqForBucket bucketReq = request.getBucketsReqAt(i);
            if (!bucketReq.hasRecords()) {
                continue;
            }
            ByteBuf records = bucketReq.getRecordsSlice();
            if (records.readableBytes() >= headerSize
                    && DefaultKvRecordBatch.hasMutationType(
                            records.nioBuffer(records.readerIndex(), headerSize))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns whether the produce-log request is for historical partition writes.
     *
     * <p>Normal and historical write buckets cannot be mixed in the same request, so the first
     * bucket determines the request type.
     */
    public static boolean hasHistoricalProduce(ProduceLogRequest produceLogRequest) {
        return produceLogRequest.getBucketsReqsCount() > 0
                && produceLogRequest.getBucketsReqAt(0).hasOriginalPartitionName();
    }

    public static List<PbAclInfo> toPbAclInfos(Collection<AclBinding> aclBindings) {
        return aclBindings.stream()
                .map(CommonRpcMessageUtils::toPbAclInfo)
                .collect(Collectors.toList());
    }

    public static List<AclBinding> toAclBindings(Collection<PbAclInfo> pbAclInfos) {
        return pbAclInfos.stream()
                .map(CommonRpcMessageUtils::toAclBinding)
                .collect(Collectors.toList());
    }

    public static List<PbAclFilter> toPbAclBindingFilters(
            Collection<AclBindingFilter> aclBindingFilters) {
        return aclBindingFilters.stream()
                .map(CommonRpcMessageUtils::toPbAclFilter)
                .collect(Collectors.toList());
    }

    public static List<AclBindingFilter> toAclBindingFilters(Collection<PbAclFilter> pbAclFilters) {
        return pbAclFilters.stream()
                .map(CommonRpcMessageUtils::toAclFilter)
                .collect(Collectors.toList());
    }

    public static AclBinding toAclBinding(PbAclInfo pbAclInfo) {
        return new AclBinding(
                new Resource(
                        ResourceType.fromCode((byte) pbAclInfo.getResourceType()),
                        pbAclInfo.getResourceName()),
                new AccessControlEntry(
                        new FlussPrincipal(
                                pbAclInfo.getPrincipalName(), pbAclInfo.getPrincipalType()),
                        pbAclInfo.getHost(),
                        OperationType.fromCode((byte) pbAclInfo.getOperationType()),
                        PermissionType.fromCode((byte) pbAclInfo.getPermissionType())));
    }

    public static PbAclInfo toPbAclInfo(AclBinding aclBinding) {
        return new PbAclInfo()
                .setResourceType(aclBinding.getResource().getType().getCode())
                .setResourceName(aclBinding.getResource().getName())
                .setPrincipalName(aclBinding.getAccessControlEntry().getPrincipal().getName())
                .setPrincipalType(aclBinding.getAccessControlEntry().getPrincipal().getType())
                .setHost(aclBinding.getAccessControlEntry().getHost())
                .setOperationType(aclBinding.getAccessControlEntry().getOperationType().getCode())
                .setPermissionType(
                        aclBinding.getAccessControlEntry().getPermissionType().getCode());
    }

    public static PbAclFilter toPbAclFilter(AclBindingFilter aclBindingFilter) {
        AccessControlEntryFilter accessControlEntryFilter = aclBindingFilter.getEntryFilter();
        ResourceFilter resourceFilter = aclBindingFilter.getResourceFilter();

        PbAclFilter pbAclFilter = new PbAclFilter();
        pbAclFilter
                .setResourceType(resourceFilter.getType().getCode())
                .setOperationType(accessControlEntryFilter.getOperationType().getCode())
                .setPermissionType(accessControlEntryFilter.getPermissionType().getCode());
        if (resourceFilter.getName() != null) {
            pbAclFilter.setResourceName(resourceFilter.getName());
        }

        if (accessControlEntryFilter.getPrincipal() != null
                && accessControlEntryFilter.getPrincipal().getName() != null) {
            pbAclFilter.setPrincipalName(accessControlEntryFilter.getPrincipal().getName());
        }

        if (accessControlEntryFilter.getPrincipal() != null
                && accessControlEntryFilter.getPrincipal().getType() != null) {
            pbAclFilter.setPrincipalType(accessControlEntryFilter.getPrincipal().getType());
        }

        if (accessControlEntryFilter.getHost() != null) {
            pbAclFilter.setHost(accessControlEntryFilter.getHost());
        }
        return pbAclFilter;
    }

    public static AclBindingFilter toAclFilter(PbAclFilter pbAclFilter) {
        return new AclBindingFilter(
                new ResourceFilter(
                        ResourceType.fromCode((byte) pbAclFilter.getResourceType()),
                        pbAclFilter.hasResourceName() ? pbAclFilter.getResourceName() : null),
                new AccessControlEntryFilter(
                        pbAclFilter.hasPrincipalName() && pbAclFilter.hasPrincipalType()
                                ? new FlussPrincipal(
                                        pbAclFilter.getPrincipalName(),
                                        pbAclFilter.getPrincipalType())
                                : null,
                        pbAclFilter.hasHost() ? pbAclFilter.getHost() : null,
                        OperationType.fromCode((byte) pbAclFilter.getOperationType()),
                        PermissionType.fromCode((byte) pbAclFilter.getPermissionType())));
    }

    public static FetchLogResultForBucket getFetchLogResultForBucket(
            TableBucket tb, TablePath tp, PbFetchLogRespForBucket respForBucket) {
        FetchLogResultForBucket fetchLogResultForBucket;
        if (respForBucket.hasErrorCode()) {
            fetchLogResultForBucket =
                    FetchLogResultForBucket.error(tb, ApiError.fromErrorMessage(respForBucket));
        } else {
            long minRetainOffset =
                    respForBucket.hasMinRetainOffset() ? respForBucket.getMinRetainOffset() : -1L;
            long allIndexAckedOffset =
                    respForBucket.hasAllIndexAckedOffset()
                            ? respForBucket.getAllIndexAckedOffset()
                            : -1L;
            Long syncIndexWatermark =
                    respForBucket.hasSyncIndexWatermark()
                            ? respForBucket.getSyncIndexWatermark()
                            : null;
            if (respForBucket.hasRemoteLogFetchInfo()) {
                PbRemoteLogFetchInfo pbRlfInfo = respForBucket.getRemoteLogFetchInfo();
                String partitionName =
                        pbRlfInfo.hasPartitionName() ? pbRlfInfo.getPartitionName() : null;
                PhysicalTablePath physicalTablePath = PhysicalTablePath.of(tp, partitionName);
                List<RemoteLogSegment> remoteLogSegmentList = new ArrayList<>();
                for (PbRemoteLogSegment pbRemoteLogSegment : pbRlfInfo.getRemoteLogSegmentsList()) {
                    long maxTimestamp =
                            pbRemoteLogSegment.hasMaxTimestamp()
                                    ? pbRemoteLogSegment.getMaxTimestamp()
                                    : -1;
                    RemoteLogSegment remoteLogSegment =
                            RemoteLogSegment.Builder.builder()
                                    .tableBucket(tb)
                                    .physicalTablePath(physicalTablePath)
                                    .remoteLogSegmentId(
                                            UUID.fromString(
                                                    pbRemoteLogSegment.getRemoteLogSegmentId()))
                                    .remoteLogEndOffset(pbRemoteLogSegment.getRemoteLogEndOffset())
                                    .remoteLogStartOffset(
                                            pbRemoteLogSegment.getRemoteLogStartOffset())
                                    .segmentSizeInBytes(pbRemoteLogSegment.getSegmentSizeInBytes())
                                    .maxTimestamp(maxTimestamp)
                                    .build();
                    remoteLogSegmentList.add(remoteLogSegment);
                }
                RemoteLogFetchInfo rlFetchInfo =
                        new RemoteLogFetchInfo(
                                pbRlfInfo.getRemoteLogTabletDir(),
                                pbRlfInfo.hasPartitionName() ? pbRlfInfo.getPartitionName() : null,
                                remoteLogSegmentList,
                                pbRlfInfo.getFirstStartPos());
                fetchLogResultForBucket =
                        FetchLogResultForBucket.remote(
                                tb,
                                rlFetchInfo,
                                respForBucket.getHighWatermark(),
                                minRetainOffset,
                                allIndexAckedOffset,
                                syncIndexWatermark);
            } else {
                ByteBuffer recordsBuffer = toByteBuffer(respForBucket.getRecordsSlice());
                LogRecords records =
                        respForBucket.hasRecords()
                                ? MemoryLogRecords.pointToByteBuffer(recordsBuffer)
                                : MemoryLogRecords.EMPTY;
                boolean hasFilteredEndOffset =
                        respForBucket.hasFilteredEndOffset()
                                && respForBucket.getFilteredEndOffset() >= 0;
                fetchLogResultForBucket =
                        FetchLogResultForBucket.records(
                                tb,
                                records,
                                respForBucket.getHighWatermark(),
                                hasFilteredEndOffset ? respForBucket.getFilteredEndOffset() : -1L,
                                minRetainOffset,
                                allIndexAckedOffset,
                                syncIndexWatermark);
            }
        }

        return fetchLogResultForBucket;
    }

    public static ByteBuffer toByteBuffer(ByteBuf buf) {
        if (buf.isDirect()) {
            return buf.nioBuffer();
        } else if (buf.hasArray()) {
            int offset = buf.arrayOffset() + buf.readerIndex();
            int length = buf.readableBytes();
            return ByteBuffer.wrap(buf.array(), offset, length);
        } else {
            // fallback to deep copy
            byte[] bytes = new byte[buf.readableBytes()];
            buf.getBytes(buf.readerIndex(), bytes);
            return ByteBuffer.wrap(bytes);
        }
    }

    public static ResolvedPartitionSpec toResolvedPartitionSpec(PbPartitionSpec pbPartitionSpec) {
        List<String> partitionKeys = new ArrayList<>();
        List<String> partitionValues = new ArrayList<>();
        for (PbKeyValue pbKeyValue : pbPartitionSpec.getPartitionKeyValuesList()) {
            partitionKeys.add(pbKeyValue.getKey());
            partitionValues.add(pbKeyValue.getValue());
        }
        return new ResolvedPartitionSpec(partitionKeys, partitionValues);
    }
}
