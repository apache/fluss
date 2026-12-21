/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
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
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableMap;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeParser;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.ByteArraySlice;

import java.util.List;

import static java.util.Arrays.asList;
import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;

/** Test data shared by consumer-offset encoding, migration and storage tests. */
final class ConsumerOffsetTestUtils {

    private static final short LEGACY_SCHEMA_ID = 1;
    static final short SCHEMA_ID = 2;

    static final Schema LEGACY_SCHEMA =
            Schema.newBuilder()
                    .column("record_type", DataTypes.INT())
                    .column("group_id", DataTypes.STRING())
                    .column("table_id", DataTypes.BIGINT())
                    .column("partition_id", DataTypes.BIGINT())
                    .column("bucket_id", DataTypes.INT())
                    .column("offset", DataTypes.BIGINT())
                    .column("metadata", DataTypes.STRING())
                    .primaryKey("record_type", "group_id", "table_id", "partition_id", "bucket_id")
                    .build();

    // FIP §4.3, independent of the schema constructed by the storage codec.
    static final DataType MEMBERS_TYPE =
            DataTypeParser.parse(
                    "ARRAY<ROW<member_id STRING, instance_id STRING, client_id STRING, client_host STRING,"
                            + " member_epoch INT, previous_member_epoch INT, member_state INT,"
                            + " rebalance_timeout_ms INT,"
                            + " subscribed_tables ARRAY<STRING>, bound_table_id BIGINT,"
                            + " assignments ARRAY<ROW<table_id BIGINT, table_path STRING,"
                            + " bucket_sets ARRAY<ROW<partition_id BIGINT, partition_name STRING,"
                            + " assigned ARRAY<INT>, pending_revocation ARRAY<INT>, target_ids ARRAY<INT>,"
                            + " assignment_epochs MAP<INT, INT>>>>>,"
                            + " extra MAP<STRING, STRING>>>");

    private ConsumerOffsetTestUtils() {}

    static ValueDecoder valueDecoder() {
        TestingSchemaGetter schemas = new TestingSchemaGetter(LEGACY_SCHEMA_ID, LEGACY_SCHEMA);
        schemas.updateLatestSchemaInfo(
                new SchemaInfo(ConsumerOffsetSchema.getTableSchema(), SCHEMA_ID));
        return ConsumerOffsetSchema.createValueDecoder(schemas);
    }

    static byte[] legacyValue(Object... fields) {
        return ValueEncoder.encodeValue(
                LEGACY_SCHEMA_ID, compactedRow(LEGACY_SCHEMA.getRowType(), fields));
    }

    static ByteArraySlice encodedOffset(
            GroupId groupId, TableBucket bucket, long offset, String metadata) {
        CompactedRow row =
                new ConsumerOffsetSchema()
                        .encodeOffsetRow(
                                groupId,
                                bucket.getTableId(),
                                bucket.getPartitionId(),
                                bucket.getBucket(),
                                new ConsumerOffsetAndMetadata(offset, metadata));
        return ByteArraySlice.wrap(ValueEncoder.encodeValue(SCHEMA_ID, row));
    }

    static ConsumerGroupMetadataRecord managedGroup(GroupId groupId) {
        TablePath orders = TablePath.of("db", "orders");
        TablePath events = TablePath.of("db", "events");
        PersistedBucketSet nonPartitioned =
                new PersistedBucketSet(
                        -1L,
                        null,
                        singleton(0),
                        singleton(3),
                        asList(0, 2),
                        ImmutableMap.of(0, 3, 3, 2));
        PersistedBucketSet steady =
                new PersistedBucketSet(
                        99L,
                        "day=1",
                        asList(1, 2),
                        emptyList(),
                        asList(2, 1),
                        ImmutableMap.of(1, 4, 2, 3));
        PersistedBucketSet revoked =
                new PersistedBucketSet(
                        100L, "day=2", singleton(4), emptyList(), emptyList(), singletonMap(4, 2));
        PersistedMember first =
                new PersistedMember(
                        "m1",
                        "instance-1",
                        "c1",
                        "host",
                        4,
                        3,
                        1,
                        30000,
                        asList(orders, events),
                        42L,
                        asList(
                                assignment(42L, orders, nonPartitioned),
                                assignment(43L, events, steady, revoked)));
        // UNRELEASED_BUCKETS: the target has no assignment epoch until the bucket is acquired.
        PersistedBucketSet waiting =
                new PersistedBucketSet(
                        100L, "day=2", emptyList(), emptyList(), singleton(4), emptyMap());
        PersistedMember second =
                member("m2", events, singletonList(assignment(43L, events, waiting)));
        return ConsumerGroupMetadataRecord.of(
                groupId, 6, 5, "uniform", 1700000000000L, asList(first, second));
    }

    static PersistedMember member(
            String id, TablePath path, List<PersistedTableAssignment> assignments) {
        return new PersistedMember(
                id, null, null, null, 5, 4, 2, 10000, singletonList(path), null, assignments);
    }

    static PersistedTableAssignment assignment(
            long tableId, TablePath path, PersistedBucketSet... buckets) {
        return new PersistedTableAssignment(tableId, path, asList(buckets));
    }
}
