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

import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.compacted.CompactedRowDeserializer;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.row.encode.CompactedRowEncoder;
import org.apache.fluss.row.encode.KeyExcludedValueCodec;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Fixed-schema system-state codecs owned by one writer or recovery helper. */
@NotThreadSafe
final class SystemKvCodec {
    private static final int SYS_NAMESPACE_COLUMN_ID = -2;
    private static final int SYS_PAYLOAD_COLUMN_ID = -3;

    static final short INDEX_PROGRESS_SCHEMA_ID = 0;
    static final long NO_PARTITION_ID = -1L;
    // Source bucket's applied exclusive end offset, not a target bucket WAL offset.
    static final Schema INDEX_PROGRESS_SCHEMA =
            Schema.newBuilder()
                    .column("main_partition_id", DataTypes.BIGINT().copy(false))
                    .column("source_bucket_id", DataTypes.INT().copy(false))
                    .column("source_offset", DataTypes.BIGINT().copy(false))
                    .primaryKey("main_partition_id", "source_bucket_id")
                    .build();

    private final KvValueLayout valueLayout;

    @Nullable private Encoding indexProgressEncoding;

    SystemKvCodec() {
        this(KvValueLayout.PLAIN);
    }

    SystemKvCodec(KvValueLayout valueLayout) {
        this.valueLayout = valueLayout;
    }

    List<EncodedSystemRecord> encodeSystemRecords(List<KvSystemRecord> records) {
        List<EncodedSystemRecord> result = new ArrayList<>(records.size());
        for (KvSystemRecord record : records) {
            checkArgument(record != null, "System record must not be null");
            Encoding encoding = encoding(record.namespace, INDEX_PROGRESS_SCHEMA_ID);
            validate(encoding, record.row, record.delete);
            byte[] key =
                    KvKeyLayout.NAMESPACED.encode(
                            record.namespace, encoding.keys.encodeKey(record.row));
            encoding.rows.startNewRow();
            for (int i = 0; i < encoding.getters.length; i++) {
                encoding.rows.encodeField(i, encoding.getters[i].getFieldOrNull(record.row));
            }
            CompactedRow fullRow = encoding.rows.finishRow();
            byte[] walPayload = ValueEncoder.encodeValue(INDEX_PROGRESS_SCHEMA_ID, fullRow);
            byte[] kvValue =
                    record.delete
                            ? null
                            : encoding.kvValueEncoder.encode(
                                    new BinaryValue(INDEX_PROGRESS_SCHEMA_ID, fullRow));
            result.add(
                    new EncodedSystemRecord(
                            record.namespace,
                            record.delete ? ChangeType.DELETE : ChangeType.UPDATE_AFTER,
                            key,
                            walPayload,
                            kvValue));
        }
        return result;
    }

    @Nullable
    EncodedSystemRecord tryDecodeSystemWalRow(
            InternalRow logRow, ChangeType changeType, int dataFieldCount) {
        if (logRow.isNullAt(dataFieldCount)) {
            checkArgument(
                    logRow.isNullAt(dataFieldCount + 1),
                    "DATA record must not carry system payload");
            return null;
        }
        KvNamespace namespace = KvNamespace.fromId(logRow.getByte(dataFieldCount));
        byte[] payload =
                logRow.isNullAt(dataFieldCount + 1) ? null : logRow.getBytes(dataFieldCount + 1);
        return decodeSystemRecord(namespace, changeType, payload);
    }

    static Schema walSchema(Schema dataSchema) {
        List<Schema.Column> columns = new ArrayList<>();
        Set<String> names = new HashSet<>();
        for (Schema.Column column : dataSchema.getColumns()) {
            names.add(column.getName());
            columns.add(
                    new Schema.Column(
                            column.getName(),
                            column.getDataType().copy(true),
                            column.getComment().orElse(null),
                            column.getColumnId(),
                            column.getAggFunction().orElse(null)));
        }
        columns.add(
                new Schema.Column(
                        uniqueColumnName(names, "__ns"),
                        DataTypes.TINYINT(),
                        null,
                        SYS_NAMESPACE_COLUMN_ID));
        columns.add(
                new Schema.Column(
                        uniqueColumnName(names, "__sys_payload"),
                        DataTypes.BYTES(),
                        null,
                        SYS_PAYLOAD_COLUMN_ID));
        return Schema.newBuilder()
                .fromColumns(columns)
                .highestFieldId(dataSchema.getHighestFieldId())
                .build();
    }

    static SchemaGetter walSchemaGetter(SchemaGetter delegate) {
        return new SchemaGetter() {
            private final Map<Integer, Schema> schemas = new HashMap<>();

            @Override
            public Schema getSchema(int schemaId) {
                return schemas.computeIfAbsent(
                        schemaId,
                        id -> {
                            Schema schema = delegate.getSchema(id);
                            return schema == null ? null : walSchema(schema);
                        });
            }

            @Override
            public CompletableFuture<SchemaInfo> getSchemaInfoAsync(int schemaId) {
                return delegate.getSchemaInfoAsync(schemaId).thenApply(this::wrapInfo);
            }

            @Override
            public SchemaInfo getLatestSchemaInfo() {
                return wrapInfo(delegate.getLatestSchemaInfo());
            }

            @Override
            public SchemaInfo refreshLatestSchemaInfo() {
                return wrapInfo(delegate.refreshLatestSchemaInfo());
            }

            @Override
            public void release() {
                schemas.clear();
            }

            private SchemaInfo wrapInfo(SchemaInfo info) {
                return new SchemaInfo(getSchema(info.getSchemaId()), info.getSchemaId());
            }
        };
    }

    static InternalRow toSystemWalRow(int walFieldCount, EncodedSystemRecord record) {
        GenericRow row = new GenericRow(walFieldCount);
        row.setField(walFieldCount - 2, record.namespace.id());
        row.setField(walFieldCount - 1, record.walPayload);
        return row;
    }

    private Encoding encoding(KvNamespace namespace, short schemaId) {
        if (namespace == KvNamespace.DATA) {
            throw new IllegalArgumentException("DATA uses the batch schema");
        } else if (namespace != KvNamespace.INDEX_PROGRESS) {
            throw new IllegalArgumentException("Unsupported system namespace: " + namespace);
        }
        checkArgument(
                schemaId == INDEX_PROGRESS_SCHEMA_ID,
                "Unknown INDEX_PROGRESS schema id: %s",
                schemaId);
        if (indexProgressEncoding == null) {
            indexProgressEncoding =
                    new Encoding(INDEX_PROGRESS_SCHEMA_ID, INDEX_PROGRESS_SCHEMA, valueLayout);
        }
        return indexProgressEncoding;
    }

    private EncodedSystemRecord decodeSystemRecord(
            KvNamespace namespace, ChangeType type, @Nullable byte[] payload) {
        checkArgument(
                type == ChangeType.UPDATE_AFTER || type == ChangeType.DELETE,
                "Invalid system change type: %s",
                type);
        int rowOffset = KvValueLayout.PLAIN.rowPayloadOffset();
        checkArgument(payload != null && payload.length > rowOffset, "Invalid system payload");
        MemorySegment segment = MemorySegment.wrap(payload);
        short schemaId = KvValueLayout.PLAIN.readSchemaId(segment);
        Encoding encoding = encoding(namespace, schemaId);
        CompactedRow row = new CompactedRow(encoding.types.length, encoding.deserializer);
        row.pointTo(segment, rowOffset, payload.length - rowOffset);
        validate(encoding, row, type == ChangeType.DELETE);
        byte[] key = KvKeyLayout.NAMESPACED.encode(namespace, encoding.keys.encodeKey(row));
        return new EncodedSystemRecord(
                namespace,
                type,
                key,
                payload,
                type == ChangeType.DELETE
                        ? null
                        : encoding.kvValueEncoder.encode(new BinaryValue(schemaId, row)));
    }

    static SchemaGetter fixedSchemaGetter(int schemaId, Schema schema) {
        SchemaInfo info = new SchemaInfo(schema, schemaId);
        return new SchemaGetter() {
            @Override
            public Schema getSchema(int requestedId) {
                return requestedId == schemaId ? schema : null;
            }

            @Override
            public CompletableFuture<SchemaInfo> getSchemaInfoAsync(int requestedId) {
                return CompletableFuture.completedFuture(requestedId == schemaId ? info : null);
            }

            @Override
            public SchemaInfo getLatestSchemaInfo() {
                return info;
            }

            @Override
            public SchemaInfo refreshLatestSchemaInfo() {
                return info;
            }

            @Override
            public void release() {}
        };
    }

    private void validate(Encoding encoding, InternalRow row, boolean delete) {
        checkArgument(
                row.getFieldCount() == encoding.types.length,
                "System row must use the full namespace schema");
        for (int key : encoding.primaryKeys) {
            checkArgument(!row.isNullAt(key), "System primary key must not be null");
        }
        long partitionId = row.getLong(0);
        checkArgument(
                valueLayout.hasValueTag() ? partitionId >= 0 : partitionId == NO_PARTITION_ID,
                "Invalid INDEX_PROGRESS main partition ID: %s",
                partitionId);
        if (!delete) {
            for (int i = 0; i < encoding.types.length; i++) {
                checkArgument(
                        encoding.types[i].isNullable() || !row.isNullAt(i),
                        "System NOT NULL field must not be null: %s",
                        i);
            }
        }
    }

    private static String uniqueColumnName(Set<String> names, String name) {
        while (names.contains(name)) {
            name += "_";
        }
        return name;
    }

    static final class EncodedSystemRecord {
        final KvNamespace namespace;
        final ChangeType changeType;
        final byte[] key;
        final byte[] walPayload;
        @Nullable private final byte[] kvValue;

        EncodedSystemRecord(
                KvNamespace namespace,
                ChangeType type,
                byte[] key,
                byte[] walPayload,
                @Nullable byte[] kvValue) {
            this.namespace = namespace;
            this.changeType = type;
            this.key = key;
            this.walPayload = walPayload;
            this.kvValue = kvValue;
        }

        @Nullable
        byte[] kvValue() {
            return kvValue;
        }

        long stateBytes() {
            return (long) key.length + (kvValue == null ? 0L : kvValue.length);
        }
    }

    private static final class Encoding {
        final DataType[] types;
        final int[] primaryKeys;
        final InternalRow.FieldGetter[] getters;
        final CompactedKeyEncoder keys;
        final CompactedRowEncoder rows;
        final CompactedRowDeserializer deserializer;

        final KeyExcludedValueCodec.Encoder kvValueEncoder;

        Encoding(short schemaId, Schema schema, KvValueLayout valueLayout) {
            types = schema.getRowType().getChildren().toArray(new DataType[0]);
            primaryKeys = schema.getPrimaryKeyIndexes();
            // Keep NOT NULL types for upsert validation; nullable encoding permits key-only DELETE.
            DataType[] nullable =
                    Arrays.stream(types).map(t -> t.copy(true)).toArray(DataType[]::new);
            getters = InternalRow.createFieldGetters(RowType.of(nullable));
            keys =
                    CompactedKeyEncoder.createKeyEncoder(
                            schema.getRowType(), schema.getPrimaryKeyColumnNames());
            rows = new CompactedRowEncoder(nullable);
            deserializer = new CompactedRowDeserializer(nullable);
            kvValueEncoder =
                    KeyExcludedValueCodec.create(
                                    fixedSchemaGetter(schemaId, schema),
                                    valueLayout,
                                    schema.getPrimaryKeyColumnNames(),
                                    KvKeyLayout.NAMESPACED)
                            .newEncoder(valueLayout.hasValueTag() ? row -> row.getLong(0) : null);
        }
    }
}
