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
import org.apache.fluss.server.metadata.FixedSchemaGetter;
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
    static final int INDEX_PROGRESS_OFFSET_FIELD_INDEX = 2;
    // Source bucket's applied exclusive end offset, not a target bucket WAL offset.
    static final Schema INDEX_PROGRESS_SCHEMA =
            Schema.newBuilder()
                    .column("source_partition_id", DataTypes.BIGINT().copy(false))
                    .column("source_bucket_id", DataTypes.INT().copy(false))
                    .column("source_offset", DataTypes.BIGINT().copy(false))
                    .primaryKey("source_partition_id", "source_bucket_id")
                    .build();

    private final KvValueLayout valueLayout;

    @Nullable private NamespaceCodec indexProgressCodec;

    SystemKvCodec(KvValueLayout valueLayout) {
        this.valueLayout = valueLayout;
    }

    /**
     * Decodes a stored system value into a reusable row backed by the decoder's internal buffer.
     * Callers must consume the returned row before the next decode call.
     */
    InternalRow decodeValue(KvNamespace namespace, byte[] physicalKey, byte[] storedValue) {
        return namespaceCodec(namespace).decodeValue(physicalKey, storedValue);
    }

    List<EncodedSystemRecord> encodeSystemRecords(List<KvSystemRecord> records) {
        List<EncodedSystemRecord> result = new ArrayList<>(records.size());
        for (KvSystemRecord record : records) {
            checkArgument(record != null, "System record must not be null");
            result.add(namespaceCodec(record.namespace).encode(record));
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
        return namespaceCodec(namespace).decodeWal(changeType, payload);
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

    private NamespaceCodec namespaceCodec(KvNamespace namespace) {
        if (namespace == KvNamespace.DATA) {
            throw new IllegalArgumentException("DATA uses the batch schema");
        } else if (namespace != KvNamespace.INDEX_PROGRESS) {
            throw new IllegalArgumentException("Unsupported system namespace: " + namespace);
        }
        if (indexProgressCodec == null) {
            indexProgressCodec =
                    new NamespaceCodec(
                            KvNamespace.INDEX_PROGRESS,
                            INDEX_PROGRESS_SCHEMA_ID,
                            INDEX_PROGRESS_SCHEMA,
                            valueLayout);
        }
        return indexProgressCodec;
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

    private static final class NamespaceCodec {
        private final KvNamespace namespace;
        private final short schemaId;
        private final KvValueLayout valueLayout;
        private final DataType[] types;
        private final int[] primaryKeys;
        private final InternalRow.FieldGetter[] getters;
        private final CompactedKeyEncoder keys;
        private final CompactedRowEncoder rows;
        private final CompactedRowDeserializer deserializer;
        private final KeyExcludedValueCodec.Encoder kvValueEncoder;
        private final KeyExcludedValueCodec.Decoder kvValueDecoder;

        NamespaceCodec(
                KvNamespace namespace, short schemaId, Schema schema, KvValueLayout valueLayout) {
            this.namespace = namespace;
            this.schemaId = schemaId;
            this.valueLayout = valueLayout;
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
            KeyExcludedValueCodec codec =
                    KeyExcludedValueCodec.create(
                            new FixedSchemaGetter(schemaId, schema),
                            valueLayout,
                            schema.getPrimaryKeyColumnNames(),
                            KvKeyLayout.NAMESPACED);
            kvValueEncoder =
                    codec.newEncoder(valueLayout.hasValueTag() ? row -> row.getLong(0) : null);
            kvValueDecoder = codec.newDecoder();
        }

        EncodedSystemRecord encode(KvSystemRecord record) {
            validate(record.row, record.delete);
            rows.startNewRow();
            for (int i = 0; i < getters.length; i++) {
                rows.encodeField(i, getters[i].getFieldOrNull(record.row));
            }
            CompactedRow fullRow = rows.finishRow();
            byte[] walPayload = ValueEncoder.encodeValue(schemaId, fullRow);
            return buildRecord(
                    record.delete ? ChangeType.DELETE : ChangeType.UPDATE_AFTER,
                    fullRow,
                    walPayload);
        }

        EncodedSystemRecord decodeWal(ChangeType type, @Nullable byte[] payload) {
            checkArgument(
                    type == ChangeType.UPDATE_AFTER || type == ChangeType.DELETE,
                    "Invalid system change type: %s",
                    type);
            int rowOffset = KvValueLayout.PLAIN.rowPayloadOffset();
            checkArgument(payload != null && payload.length > rowOffset, "Invalid system payload");
            MemorySegment segment = MemorySegment.wrap(payload);
            checkSchemaId(KvValueLayout.PLAIN.readSchemaId(segment));
            CompactedRow row = new CompactedRow(types.length, deserializer);
            row.pointTo(segment, rowOffset, payload.length - rowOffset);
            validate(row, type == ChangeType.DELETE);
            return buildRecord(type, row, payload);
        }

        InternalRow decodeValue(byte[] physicalKey, byte[] storedValue) {
            checkSchemaId(valueLayout.readSchemaId(MemorySegment.wrap(storedValue)));
            return kvValueDecoder.decode(namespace, physicalKey, storedValue).row;
        }

        private EncodedSystemRecord buildRecord(
                ChangeType type, CompactedRow row, byte[] walPayload) {
            byte[] key = KvKeyLayout.NAMESPACED.encode(namespace, keys.encodeKey(row));
            return new EncodedSystemRecord(
                    namespace,
                    type,
                    key,
                    walPayload,
                    type == ChangeType.DELETE
                            ? null
                            : kvValueEncoder.encode(new BinaryValue(schemaId, row)));
        }

        private void validate(InternalRow row, boolean delete) {
            checkArgument(
                    row.getFieldCount() == types.length,
                    "System row must use the full namespace schema");
            for (int key : primaryKeys) {
                checkArgument(!row.isNullAt(key), "System primary key must not be null");
            }
            if (namespace == KvNamespace.INDEX_PROGRESS) {
                long partitionId = row.getLong(0);
                checkArgument(
                        valueLayout.hasValueTag()
                                ? partitionId >= 0
                                : partitionId == NO_PARTITION_ID,
                        "Invalid INDEX_PROGRESS source partition ID: %s",
                        partitionId);
            }
            if (!delete) {
                for (int i = 0; i < types.length; i++) {
                    checkArgument(
                            types[i].isNullable() || !row.isNullAt(i),
                            "System NOT NULL field must not be null: %s",
                            i);
                }
            }
        }

        private void checkSchemaId(short actualSchemaId) {
            checkArgument(
                    actualSchemaId == schemaId,
                    "Unknown %s schema id: %s",
                    namespace,
                    actualSchemaId);
        }
    }
}
