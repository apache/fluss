/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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
import org.apache.fluss.utils.ByteArraySlice;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static java.util.Arrays.asList;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.encodedOffset;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.legacyValue;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.valueDecoder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

/** Tests for the consumer-offset fetch path. */
class ConsumerGroupManagerFetchTest {

    private static final GroupId GROUP_ID = GroupId.of("group-1");

    private final Map<TableBucket, ConsumerOffsetAndMetadata> offsets = new LinkedHashMap<>();

    @Test
    void testReadSelectedOffsetsPreservesOrderAndReturnsNoOffset() {
        TableBucket committed = new TableBucket(10L, 3);
        TableBucket missing = new TableBucket(10L, 1);
        ConsumerGroupManager.populateSelectedOffsets(
                asList(committed, missing),
                asList(encodedOffset(GROUP_ID, committed, 42L, "metadata"), null),
                valueDecoder(),
                offsets);

        assertThat(offsets)
                .containsExactly(
                        entry(committed, new ConsumerOffsetAndMetadata(42L, "metadata")),
                        entry(missing, null));
    }

    @Test
    void testReadAllOffsetsRestoresPartitionedAndNonPartitionedBuckets() {
        TableBucket nonPartitioned = new TableBucket(10L, 0);
        TableBucket partitioned = new TableBucket(11L, 7L, 1);
        ConsumerGroupManager.populateAllOffsets(
                asList(
                        encodedOffset(GROUP_ID, nonPartitioned, 10L, ""),
                        encodedOffset(GROUP_ID, partitioned, 20L, "p")),
                valueDecoder(),
                offsets);

        assertThat(offsets)
                .containsExactly(
                        entry(nonPartitioned, new ConsumerOffsetAndMetadata(10L, "")),
                        entry(partitioned, new ConsumerOffsetAndMetadata(20L, "p")));
    }

    @Test
    void testReadAllOffsetsSupportsMixedSchemaVersions() {
        TableBucket oldBucket = new TableBucket(10L, 0);
        TableBucket newBucket = new TableBucket(11L, 1);
        byte[] legacy = legacyValue(1, GROUP_ID.getGroupId(), 10L, -1L, 0, 10L, "old");
        ConsumerGroupManager.populateAllOffsets(
                asList(ByteArraySlice.wrap(legacy), encodedOffset(GROUP_ID, newBucket, 20L, "new")),
                valueDecoder(),
                offsets);

        assertThat(offsets)
                .containsExactly(
                        entry(oldBucket, new ConsumerOffsetAndMetadata(10L, "old")),
                        entry(newBucket, new ConsumerOffsetAndMetadata(20L, "new")));
    }
}
