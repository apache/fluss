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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.bucketing.FlussBucketingFunction;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalArray;
import org.apache.fluss.row.InternalMap;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.encode.CompactedRowEncoder;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableList;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableMap;
import org.apache.fluss.shaded.guava32.com.google.common.collect.Sets;
import org.apache.fluss.shaded.guava32.com.google.common.primitives.Ints;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.apache.fluss.types.DataTypes.ARRAY;
import static org.apache.fluss.types.DataTypes.BIGINT;
import static org.apache.fluss.types.DataTypes.FIELD;
import static org.apache.fluss.types.DataTypes.INT;
import static org.apache.fluss.types.DataTypes.MAP;
import static org.apache.fluss.types.DataTypes.ROW;
import static org.apache.fluss.types.DataTypes.STRING;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Schema and encoding helpers for the {@code sys.consumer_offsets} system table. */
@Internal
public final class ConsumerOffsetSchema {

    private static final String GROUP_ID_COLUMN = "group_id";
    private static final String RECORD_TYPE_COLUMN = "record_type";
    private static final String TABLE_ID_COLUMN = "table_id";
    private static final String PARTITION_ID_COLUMN = "partition_id";
    private static final String BUCKET_ID_COLUMN = "bucket_id";
    private static final String OFFSET_COLUMN = "offset";
    private static final String METADATA_COLUMN = "metadata";

    /** Record type for consumer offset commits. */
    public static final int OFFSET_COMMIT_RECORD_TYPE = 1;

    /** Record type for consumer group metadata. */
    public static final int GROUP_METADATA_RECORD_TYPE = 2;

    static final int LEGACY_COLUMN_COUNT = 7;

    /** Sentinel used for non-partitioned tables because primary-key columns cannot be null. */
    public static final long NON_PARTITIONED_PARTITION_ID = -1L;

    /** Sentinel table ID used by group metadata rows. */
    private static final long GROUP_METADATA_TABLE_ID = -1L;

    /** Sentinel bucket ID used by group metadata rows. */
    private static final int GROUP_METADATA_BUCKET_ID = -1;

    private static final List<String> PRIMARY_KEYS =
            Collections.unmodifiableList(
                    Arrays.asList(
                            RECORD_TYPE_COLUMN,
                            GROUP_ID_COLUMN,
                            TABLE_ID_COLUMN,
                            PARTITION_ID_COLUMN,
                            BUCKET_ID_COLUMN));

    private static final List<String> GROUP_LOOKUP_PREFIX_KEYS =
            Collections.unmodifiableList(Arrays.asList(RECORD_TYPE_COLUMN, GROUP_ID_COLUMN));

    private static final RowType BUCKET_SET_TYPE =
            ROW(
                    FIELD(PARTITION_ID_COLUMN, BIGINT()),
                    FIELD("partition_name", STRING()),
                    FIELD("assigned", ARRAY(INT())),
                    FIELD("pending_revocation", ARRAY(INT())),
                    FIELD("target_ids", ARRAY(INT())),
                    FIELD("assignment_epochs", MAP(INT(), INT())));

    private static final RowType ASSIGNMENT_TYPE =
            ROW(
                    FIELD(TABLE_ID_COLUMN, BIGINT()),
                    FIELD("table_path", STRING()),
                    FIELD("bucket_sets", ARRAY(BUCKET_SET_TYPE)));

    private static final RowType MEMBER_TYPE =
            ROW(
                    FIELD("member_id", STRING()),
                    FIELD("instance_id", STRING()),
                    FIELD("client_id", STRING()),
                    FIELD("client_host", STRING()),
                    FIELD("member_epoch", INT()),
                    FIELD("previous_member_epoch", INT()),
                    FIELD("member_state", INT()),
                    FIELD("rebalance_timeout_ms", INT()),
                    FIELD("subscribed_tables", ARRAY(STRING())),
                    FIELD("bound_table_id", BIGINT()),
                    FIELD("assignments", ARRAY(ASSIGNMENT_TYPE)),
                    FIELD("extra", MAP(STRING(), STRING())));

    private static final Schema TABLE_SCHEMA = createTableSchema();
    private static final RowType ROW_TYPE = TABLE_SCHEMA.getRowType();
    private static final DataType[] DATA_TYPES = ROW_TYPE.getChildren().toArray(new DataType[0]);

    /** Encoded prefix for all group metadata rows. Must not be modified. */
    static final byte[] GROUP_METADATA_PREFIX =
            KeyEncoder.ofBucketKeyEncoder(
                            ROW_TYPE, Collections.singletonList(RECORD_TYPE_COLUMN), null)
                    .encodeKey(GenericRow.of(GROUP_METADATA_RECORD_TYPE));

    private final ThreadLocal<CompactedRowEncoder> rowEncoder =
            ThreadLocal.withInitial(() -> new CompactedRowEncoder(DATA_TYPES));
    // sys.consumer_offsets has no lake format, so ofPrimaryKeyEncoder uses compacted keys
    // for both KV v1 and v2. Passing the full primary key and a null lake format to
    // ofBucketKeyEncoder selects the same encoding without requiring a TableConfig.
    private final ThreadLocal<KeyEncoder> primaryKeyEncoder =
            ThreadLocal.withInitial(
                    () -> KeyEncoder.ofBucketKeyEncoder(ROW_TYPE, PRIMARY_KEYS, null));
    private final ThreadLocal<KeyEncoder> groupBucketKeyEncoder =
            ThreadLocal.withInitial(
                    () ->
                            KeyEncoder.ofBucketKeyEncoder(
                                    ROW_TYPE, Collections.singletonList(GROUP_ID_COLUMN), null));
    private final ThreadLocal<KeyEncoder> groupLookupPrefixEncoder =
            ThreadLocal.withInitial(
                    () -> KeyEncoder.ofBucketKeyEncoder(ROW_TYPE, GROUP_LOOKUP_PREFIX_KEYS, null));

    /** Returns the schema of the consumer-offset system table. */
    public static Schema getTableSchema() {
        return TABLE_SCHEMA;
    }

    /** Returns the primary-key columns in encoding order. */
    public static List<String> getPrimaryKeys() {
        return PRIMARY_KEYS;
    }

    /** Returns the column used to distribute rows across table buckets. */
    public static String getBucketKeyColumn() {
        return GROUP_ID_COLUMN;
    }

    /** Encodes the complete primary key of an offset row. */
    public byte[] encodeOffsetKey(GroupId groupId, long tableId, Long partitionId, int bucketId) {
        return encodeOffsetKey(
                GenericRow.of(
                        OFFSET_COMMIT_RECORD_TYPE,
                        BinaryString.fromString(groupId.getGroupId()),
                        tableId,
                        partitionId == null ? NON_PARTITIONED_PARTITION_ID : partitionId,
                        bucketId));
    }

    /** Creates a decoder for values stored with the consumer-offset schema. */
    public static ValueDecoder createValueDecoder(SchemaGetter schemaGetter) {
        return new ValueDecoder(schemaGetter, KvFormat.COMPACTED, KvValueLayout.PLAIN);
    }

    /** Converts a decoded offset row into its committed offset and metadata. */
    static ConsumerOffsetAndMetadata toOffsetAndMetadata(InternalRow row) {
        return new ConsumerOffsetAndMetadata(
                row.getLong(5), row.isNullAt(6) ? null : row.getString(6).toString());
    }

    /** Converts a decoded offset row into its source table bucket. */
    static TableBucket toTableBucket(InternalRow row) {
        long partitionId = row.getLong(3);
        return new TableBucket(row.getLong(2), partitionId < 0 ? null : partitionId, row.getInt(4));
    }

    /** Encodes the bucket key used to route a group to its offsets-table bucket. */
    public byte[] encodeGroupBucketKey(GroupId groupId) {
        // The bucket-key encoder reads group_id from column 1; record_type is only a placeholder.
        return groupBucketKeyEncoder
                .get()
                .encodeKey(
                        GenericRow.of(
                                OFFSET_COMMIT_RECORD_TYPE,
                                BinaryString.fromString(groupId.getGroupId())));
    }

    /**
     * Encodes the {@code record_type} and {@code group_id} prefix used to enumerate a group's
     * committed offsets.
     */
    public byte[] encodeOffsetCommitPrefix(GroupId groupId) {
        return groupLookupPrefixEncoder
                .get()
                .encodeKey(
                        GenericRow.of(
                                OFFSET_COMMIT_RECORD_TYPE,
                                BinaryString.fromString(groupId.getGroupId())));
    }

    /** Encodes the complete primary key of a group metadata row. */
    public byte[] encodeGroupMetadataKey(GroupId groupId) {
        return primaryKeyEncoder
                .get()
                .encodeKey(
                        GenericRow.of(
                                GROUP_METADATA_RECORD_TYPE,
                                BinaryString.fromString(groupId.getGroupId()),
                                GROUP_METADATA_TABLE_ID,
                                NON_PARTITIONED_PARTITION_ID,
                                GROUP_METADATA_BUCKET_ID));
    }

    /** Encodes the marker for a simple group without assignment state. */
    public CompactedRow encodeGroupMetadataRow(GroupId groupId) {
        return encodeGroupMetadataRow(ConsumerGroupMetadataRecord.simple(groupId));
    }

    /** Encodes one group snapshot in the thread-local row buffer. */
    public CompactedRow encodeGroupMetadataRow(ConsumerGroupMetadataRecord group) {
        CompactedRowEncoder encoder =
                startRow(
                        GROUP_METADATA_RECORD_TYPE,
                        group.getGroupId(),
                        GROUP_METADATA_TABLE_ID,
                        null,
                        GROUP_METADATA_BUCKET_ID);
        encoder.encodeField(5, -1L);
        encoder.encodeField(6, null);
        encoder.encodeField(7, group.getGroupEpoch());
        encoder.encodeField(8, group.getTargetAssignmentEpoch());
        encoder.encodeField(9, BinaryString.fromString(group.getAssignorName()));
        encoder.encodeField(10, group.getGroupStateTimestamp());
        List<PersistedMember> members = group.getMembers();
        encoder.encodeField(
                11,
                members == null ? null : encodeArray(members, ConsumerOffsetSchema::encodeMember));
        return encoder.finishRow();
    }

    /** Decodes both legacy seven-column markers and evolved group snapshots. */
    public static ConsumerGroupMetadataRecord decodeGroupMetadataRow(InternalRow row) {
        checkArgument(
                row.getInt(0) == GROUP_METADATA_RECORD_TYPE, "Expected a group metadata row.");
        int fields = row.getFieldCount();
        return new ConsumerGroupMetadataRecord(
                GroupId.of(row.getString(1).toString()),
                fields <= 7 || row.isNullAt(7) ? null : row.getInt(7),
                fields <= 8 || row.isNullAt(8) ? null : row.getInt(8),
                fields <= 9 ? null : nullableString(row, 9),
                fields <= 10 || row.isNullAt(10) ? null : row.getLong(10),
                fields <= 11 || row.isNullAt(11)
                        ? null
                        : decodeRows(
                                row.getArray(11), MEMBER_TYPE, ConsumerOffsetSchema::decodeMember));
    }

    /** Encodes the complete primary key of an already materialized offset row. */
    byte[] encodeOffsetKey(InternalRow row) {
        return primaryKeyEncoder.get().encodeKey(row);
    }

    int bucketFor(GroupId groupId, int bucketCount) {
        return FlussBucketingFunction.bucketForRowKey(encodeGroupBucketKey(groupId), bucketCount);
    }

    /** The returned row uses this thread's buffer until its next call to this method. */
    CompactedRow encodeOffsetRow(
            GroupId groupId,
            long tableId,
            Long partitionId,
            int bucketId,
            ConsumerOffsetAndMetadata offsetAndMetadata) {
        CompactedRowEncoder encoder =
                startRow(OFFSET_COMMIT_RECORD_TYPE, groupId, tableId, partitionId, bucketId);
        encoder.encodeField(5, offsetAndMetadata.getOffset());
        encoder.encodeField(6, offsetAndMetadata.getMetadata());
        for (int i = LEGACY_COLUMN_COUNT; i < DATA_TYPES.length; i++) {
            encoder.encodeField(i, null);
        }
        return encoder.finishRow();
    }

    private CompactedRowEncoder startRow(
            int recordType, GroupId groupId, long tableId, Long partitionId, int bucketId) {
        CompactedRowEncoder encoder = rowEncoder.get();
        encoder.startNewRow();
        encoder.encodeField(0, recordType);
        encoder.encodeField(1, BinaryString.fromString(groupId.getGroupId()));
        encoder.encodeField(2, tableId);
        encoder.encodeField(3, partitionId == null ? NON_PARTITIONED_PARTITION_ID : partitionId);
        encoder.encodeField(4, bucketId);
        return encoder;
    }

    private static GenericRow encodeMember(PersistedMember member) {
        return GenericRow.of(
                BinaryString.fromString(member.getMemberId()),
                BinaryString.fromString(member.getInstanceId()),
                BinaryString.fromString(member.getClientId()),
                BinaryString.fromString(member.getClientHost()),
                member.getMemberEpoch(),
                member.getPreviousMemberEpoch(),
                member.getMemberState(),
                member.getRebalanceTimeoutMs(),
                encodeArray(
                        member.getSubscribedTables(),
                        path -> BinaryString.fromString(path.toString())),
                member.getBoundTableId(),
                encodeArray(member.getAssignments(), ConsumerOffsetSchema::encodeAssignment),
                null); // extra is reserved
    }

    private static PersistedMember decodeMember(InternalRow row) {
        InternalArray subscriptions = row.getArray(8);
        ImmutableList.Builder<TablePath> tables = ImmutableList.builder();
        for (int i = 0; i < subscriptions.size(); i++) {
            tables.add(decodeTablePath(subscriptions.getString(i)));
        }
        return new PersistedMember(
                row.getString(0).toString(),
                nullableString(row, 1),
                nullableString(row, 2),
                nullableString(row, 3),
                row.getInt(4),
                row.getInt(5),
                row.getInt(6),
                row.getInt(7),
                tables.build(),
                row.isNullAt(9) ? null : row.getLong(9),
                decodeRows(
                        row.getArray(10), ASSIGNMENT_TYPE, ConsumerOffsetSchema::decodeAssignment));
    }

    private static GenericRow encodeAssignment(PersistedTableAssignment assignment) {
        return GenericRow.of(
                assignment.getTableId(),
                BinaryString.fromString(assignment.getTablePath().toString()),
                encodeArray(assignment.getBucketSets(), ConsumerOffsetSchema::encodeBucketSet));
    }

    private static PersistedTableAssignment decodeAssignment(InternalRow row) {
        return new PersistedTableAssignment(
                row.getLong(0),
                decodeTablePath(row.getString(1)),
                decodeRows(
                        row.getArray(2), BUCKET_SET_TYPE, ConsumerOffsetSchema::decodeBucketSet));
    }

    private static GenericRow encodeBucketSet(PersistedBucketSet buckets) {
        Map<Integer, Integer> epochs = buckets.getAssignmentEpochs();
        checkArgument(
                epochs.keySet()
                        .equals(Sets.union(buckets.getAssigned(), buckets.getPendingRevocation())),
                "Assignment epochs must cover exactly the assigned and pending revocation buckets.");
        return GenericRow.of(
                buckets.getPartitionId(),
                BinaryString.fromString(buckets.getPartitionName()),
                new GenericArray(Ints.toArray(buckets.getAssigned())),
                new GenericArray(Ints.toArray(buckets.getPendingRevocation())),
                buckets.getTargetIds().equals(buckets.getAssigned())
                        ? null
                        : new GenericArray(Ints.toArray(buckets.getTargetIds())),
                new GenericMap(epochs));
    }

    private static PersistedBucketSet decodeBucketSet(InternalRow row) {
        List<Integer> assigned = Ints.asList(row.getArray(2).toIntArray());
        // A null target shares the current assignment. An empty array revokes all buckets.
        return new PersistedBucketSet(
                row.getLong(0),
                nullableString(row, 1),
                assigned,
                Ints.asList(row.getArray(3).toIntArray()),
                row.isNullAt(4) ? assigned : Ints.asList(row.getArray(4).toIntArray()),
                row.isNullAt(5) ? Collections.emptyMap() : decodeAssignmentEpochs(row.getMap(5)));
    }

    private static Map<Integer, Integer> decodeAssignmentEpochs(InternalMap epochs) {
        InternalArray ids = epochs.keyArray();
        InternalArray values = epochs.valueArray();
        ImmutableMap.Builder<Integer, Integer> result =
                ImmutableMap.builderWithExpectedSize(epochs.size());
        for (int i = 0; i < epochs.size(); i++) {
            result.put(ids.getInt(i), values.getInt(i));
        }
        return result.build();
    }

    private static <T> GenericArray encodeArray(List<T> values, Function<T, ?> encoder) {
        Object[] elements = new Object[values.size()];
        for (int i = 0; i < elements.length; i++) {
            elements[i] = encoder.apply(values.get(i));
        }
        return new GenericArray(elements);
    }

    private static <T> List<T> decodeRows(
            InternalArray array, RowType type, Function<InternalRow, T> decoder) {
        ImmutableList.Builder<T> values = ImmutableList.builder();
        for (int i = 0; i < array.size(); i++) {
            values.add(decoder.apply(array.getRow(i, type.getFieldCount())));
        }
        return values.build();
    }

    private static TablePath decodeTablePath(BinaryString value) {
        String path = value.toString();
        int dot = path.indexOf('.');
        checkArgument(
                dot > 0 && dot < path.length() - 1 && dot == path.lastIndexOf('.'),
                "Expected a fully qualified table path, got %s",
                path);
        return TablePath.of(path.substring(0, dot), path.substring(dot + 1));
    }

    @Nullable
    private static String nullableString(InternalRow row, int pos) {
        return row.isNullAt(pos) ? null : row.getString(pos).toString();
    }

    private static Schema createTableSchema() {
        return Schema.newBuilder()
                .column(RECORD_TYPE_COLUMN, INT())
                .column(GROUP_ID_COLUMN, STRING())
                .column(TABLE_ID_COLUMN, BIGINT())
                .column(PARTITION_ID_COLUMN, BIGINT())
                .column(BUCKET_ID_COLUMN, INT())
                .column(OFFSET_COLUMN, BIGINT())
                .column(METADATA_COLUMN, STRING())
                .column("group_epoch", INT())
                .column("target_assignment_epoch", INT())
                .column("assignor_name", STRING())
                .column("group_state_timestamp", BIGINT())
                .column("members", ARRAY(MEMBER_TYPE))
                .primaryKey(PRIMARY_KEYS)
                .build();
    }
}
