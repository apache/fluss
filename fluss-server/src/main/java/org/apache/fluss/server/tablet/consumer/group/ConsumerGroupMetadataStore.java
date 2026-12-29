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

package org.apache.fluss.server.tablet.consumer.group;

import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.protocol.Errors;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/** Local offsets-table operations used by the coordinator. */
interface ConsumerGroupMetadataStore {
    TableBucket ownerBucket(GroupId groupId);

    @Nullable
    Leader localLeader(TableBucket bucket);

    /** Binds both scan and append to the replica and epoch observed at activation. */
    interface Leader {
        /** Returns the captured epoch for comparison with a queued leadership notification. */
        int epoch();

        boolean isCurrent();

        List<ConsumerGroupMetadataRecord> scanGroupMetadata();

        boolean hasGroupMetadata(GroupId groupId);

        CompletableFuture<Void> persistGroupMetadata(ConsumerGroupMetadataRecord record);

        /** Appends offsets with a simple marker, a full TTL renewal, or no metadata row. */
        CompletableFuture<Map<TableBucket, Errors>> commitOffsets(
                GroupId groupId,
                Map<TableBucket, ConsumerOffsetAndMetadata> offsets,
                @Nullable ConsumerGroupMetadataRecord metadata);

        /** Refreshes existing offset rows for the selected keys and returns the rewritten keys. */
        CompletableFuture<Set<TableBucket>> renewOffsets(
                GroupId groupId, List<TableBucket> buckets);

        /** Deletes only the supplied offset keys, preserving group metadata. */
        CompletableFuture<Map<TableBucket, Errors>> deleteOffsets(
                GroupId groupId, List<TableBucket> buckets);

        CompletableFuture<Void> deleteGroup(GroupId groupId);
    }
}
