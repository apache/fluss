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
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.compacted.CompactedRowDeserializer;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.row.encode.CompactedRowEncoder;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Fixed-schema system-state codecs owned by one writer or recovery helper.
 *
 * <p>The trailer starts with a version byte and a little-endian int32 count, followed by entries
 * containing changeType (byte), namespace (byte), payload length (int32), and payload. Each payload
 * starts with a system schema ID (int16) followed by the compacted row. An entry needs at least six
 * header bytes and two schema ID bytes.
 */
@NotThreadSafe
final class SystemKvCodec {
    static final byte SYSTEM_STATE_VERSION = 1;

    static final short INDEX_PROGRESS_SCHEMA_ID = 0;
    // Source bucket's applied exclusive end offset, not a target bucket WAL offset.
    static final Schema INDEX_PROGRESS_SCHEMA =
            Schema.newBuilder()
                    .column("source_bucket_id", DataTypes.INT().copy(false))
                    .column("source_offset", DataTypes.BIGINT().copy(false))
                    .primaryKey("source_bucket_id")
                    .build();

    private final Map<Integer, Encoding> encodings = new HashMap<>();

    private static short schemaIdFor(KvNamespace namespace) {
        if (namespace == KvNamespace.DATA) {
            throw new IllegalArgumentException("DATA uses the batch schema");
        } else if (namespace == KvNamespace.INDEX_PROGRESS) {
            return INDEX_PROGRESS_SCHEMA_ID;
        }
        throw new IllegalArgumentException("Unsupported system namespace: " + namespace);
    }

    private static Schema schemaFor(KvNamespace namespace, short schemaId) {
        short expectedSchemaId = schemaIdFor(namespace);
        checkArgument(
                schemaId == expectedSchemaId, "Unknown INDEX_PROGRESS schema id: %s", schemaId);
        return INDEX_PROGRESS_SCHEMA;
    }

    private Encoding encoding(KvNamespace namespace, short schemaId) {
        Schema schema = schemaFor(namespace, schemaId);
        int identity = ((namespace.id() & 0xff) << 16) | (schemaId & 0xffff);
        return encodings.computeIfAbsent(identity, ignored -> new Encoding(schema));
    }

    List<EncodedSystemRecord> encodeSystemRecords(List<KvSystemRecord> records) {
        List<EncodedSystemRecord> result = new ArrayList<>(records.size());
        for (KvSystemRecord record : records) {
            checkArgument(record != null, "System record must not be null");
            Encoding encoding = encoding(record.namespace, schemaIdFor(record.namespace));
            validate(encoding, record.row, record.delete);
            byte[] key =
                    KvKeyLayout.NAMESPACED.encode(
                            record.namespace, encoding.keys.encodeKey(record.row));
            encoding.rows.startNewRow();
            for (int i = 0; i < encoding.getters.length; i++) {
                encoding.rows.encodeField(i, encoding.getters[i].getFieldOrNull(record.row));
            }
            byte[] payload =
                    ValueEncoder.encodeValue(
                            schemaIdFor(record.namespace), encoding.rows.finishRow());
            result.add(
                    new EncodedSystemRecord(
                            record.namespace,
                            record.delete ? ChangeType.DELETE : ChangeType.UPDATE_AFTER,
                            key,
                            payload,
                            record.delete ? null : payload));
        }
        return result;
    }

    byte[] serializeSystemState(List<EncodedSystemRecord> records) {
        int length = Byte.BYTES + Integer.BYTES;
        for (EncodedSystemRecord record : records) {
            length = Math.addExact(length, Math.addExact(6, record.walPayload.length));
        }
        ByteBuffer buffer = ByteBuffer.allocate(length).order(ByteOrder.LITTLE_ENDIAN);
        buffer.put(SYSTEM_STATE_VERSION).putInt(records.size());
        for (EncodedSystemRecord record : records) {
            buffer.put(record.changeType.toByteValue())
                    .put(record.namespace.id())
                    .putInt(record.walPayload.length)
                    .put(record.walPayload);
        }
        return buffer.array();
    }

    List<EncodedSystemRecord> decodeSystemState(byte[] bytes) {
        checkArgument(bytes.length >= Byte.BYTES + Integer.BYTES, "Truncated system state header");
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        byte version = buffer.get();
        checkArgument(
                version == SYSTEM_STATE_VERSION, "Unsupported system state version: %s", version);
        int count = buffer.getInt();
        checkArgument(count > 0 && count <= buffer.remaining() / 8, "Invalid system record count");
        List<EncodedSystemRecord> result = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            checkArgument(buffer.remaining() >= 6, "Truncated system record header");
            ChangeType type = ChangeType.fromByteValue(buffer.get());
            checkArgument(
                    type == ChangeType.UPDATE_AFTER || type == ChangeType.DELETE,
                    "Invalid system change type: %s",
                    type);
            KvNamespace namespace = KvNamespace.fromId(buffer.get());
            int length = buffer.getInt();
            checkArgument(
                    length >= Short.BYTES && length <= buffer.remaining(),
                    "Invalid system payload length");
            byte[] payload = new byte[length];
            buffer.get(payload);
            Encoding encoding =
                    encoding(
                            namespace,
                            KvValueLayout.PLAIN.readSchemaId(MemorySegment.wrap(payload)));
            CompactedRow row = new CompactedRow(encoding.types.length, encoding.deserializer);
            row.pointTo(MemorySegment.wrap(payload), Short.BYTES, length - Short.BYTES);
            validate(encoding, row, type == ChangeType.DELETE);
            byte[] key = KvKeyLayout.NAMESPACED.encode(namespace, encoding.keys.encodeKey(row));
            result.add(
                    new EncodedSystemRecord(
                            namespace,
                            type,
                            key,
                            payload,
                            type == ChangeType.DELETE ? null : payload));
        }
        checkArgument(!buffer.hasRemaining(), "Trailing system state bytes");
        return result;
    }

    private static void validate(Encoding encoding, InternalRow row, boolean delete) {
        checkArgument(
                row.getFieldCount() == encoding.types.length,
                "System row must use the full namespace schema");
        for (int key : encoding.primaryKeys) {
            checkArgument(!row.isNullAt(key), "System primary key must not be null");
        }
        if (!delete) {
            for (int i = 0; i < encoding.types.length; i++) {
                checkArgument(
                        encoding.types[i].isNullable() || !row.isNullAt(i),
                        "System NOT NULL field must not be null: %s",
                        i);
            }
        }
    }

    static final class EncodedSystemRecord {
        final KvNamespace namespace;
        final ChangeType changeType;
        final byte[] key;
        final byte[] walPayload;
        @Nullable final byte[] value;

        EncodedSystemRecord(
                KvNamespace namespace,
                ChangeType type,
                byte[] key,
                byte[] walPayload,
                @Nullable byte[] value) {
            this.namespace = namespace;
            this.changeType = type;
            this.key = key;
            this.walPayload = walPayload;
            this.value = value;
        }

        long stateBytes() {
            return (long) key.length + (value == null ? 0L : value.length);
        }
    }

    private static final class Encoding {
        final DataType[] types;
        final int[] primaryKeys;
        final InternalRow.FieldGetter[] getters;
        final CompactedKeyEncoder keys;
        final CompactedRowEncoder rows;
        final CompactedRowDeserializer deserializer;

        Encoding(Schema schema) {
            types = schema.getRowType().getChildren().toArray(new DataType[0]);
            primaryKeys = schema.getPrimaryKeyIndexes();
            DataType[] nullable =
                    Arrays.stream(types).map(t -> t.copy(true)).toArray(DataType[]::new);
            getters = InternalRow.createFieldGetters(RowType.of(nullable));
            keys =
                    CompactedKeyEncoder.createKeyEncoder(
                            schema.getRowType(), schema.getPrimaryKeyColumnNames());
            rows = new CompactedRowEncoder(nullable);
            deserializer = new CompactedRowDeserializer(nullable);
        }
    }
}
