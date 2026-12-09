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
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.record.ArrowReadPlan;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.ProjectedRow;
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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Fixed-envelope WAL and schema-driven KV codecs owned exclusively by one writer or recovery
 * helper. WAL append and value encoding synchronously copy borrowed rows into independently owned
 * bytes.
 */
@NotThreadSafe
final class NamespacedKvCodec {
    static final Schema WAL_SCHEMA =
            Schema.newBuilder()
                    .column("namespace_id", DataTypes.TINYINT().copy(false))
                    .column("payload", DataTypes.BYTES().copy(false))
                    .build();
    static final RowType WAL_ROW_TYPE = WAL_SCHEMA.getRowType();

    private static final LogRecordBatch.ReadContext WAL_READ_CONTEXT =
            new LogRecordBatch.ReadContext() {
                @Override
                public LogFormat getLogFormat() {
                    return LogFormat.COMPACTED;
                }

                @Override
                public RowType getRowType(int schemaId) {
                    return WAL_ROW_TYPE;
                }

                @Override
                public ArrowReadPlan getArrowReadPlan(int schemaId) {
                    throw new UnsupportedOperationException("Namespaced WAL uses COMPACTED format");
                }

                @Override
                public ProjectedRow getOutputProjectedRow(int schemaId) {
                    return null;
                }
            };

    private final SchemaGetter schemas;
    private final Map<Integer, Encoding> encodings = new HashMap<>();
    private final CompactedRowEncoder envelopeEncoder =
            new CompactedRowEncoder(WAL_ROW_TYPE.getChildren().toArray(new DataType[0]));

    NamespacedKvCodec(SchemaGetter schemas) {
        this.schemas = schemas;
    }

    byte[] physicalKey(KvNamespace namespace, short schemaId, InternalRow row) {
        return encoding(namespace, schemaId).physicalKey(namespace, row);
    }

    List<EncodedSystemRecord> encodeSystemRecords(List<KvSystemRecord> records) {
        if (records.isEmpty()) {
            return Collections.emptyList();
        }
        List<EncodedSystemRecord> result = new ArrayList<>(records.size());
        for (KvSystemRecord record : records) {
            checkArgument(record != null, "System record must not be null");
            KvNamespace namespace = record.namespace;
            short schemaId = namespace.schemaId();
            Encoding encoding = encoding(namespace, schemaId);
            InternalRow row = record.row;
            checkArgument(
                    row.getFieldCount() == encoding.types.length,
                    "System row must use the full namespace schema");
            for (int key : encoding.primaryKeyIndexes) {
                checkArgument(!row.isNullAt(key), "System primary key must not be null");
            }
            for (int i = 0; !record.delete && i < encoding.types.length; i++) {
                checkArgument(
                        encoding.types[i].isNullable() || !row.isNullAt(i),
                        "System NOT NULL field must not be null: %s",
                        i);
            }
            byte[] key = encoding.physicalKey(namespace, row);
            byte[] payload = ValueEncoder.encodeValue(schemaId, encoding.toCompactedRow(row));
            result.add(
                    new EncodedSystemRecord(
                            namespace,
                            record.delete ? ChangeType.DELETE : ChangeType.UPDATE_AFTER,
                            key,
                            payload,
                            record.delete ? null : payload));
        }
        return result;
    }

    static final class EncodedSystemRecord {
        final KvNamespace namespace;
        final ChangeType type;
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
            this.type = type;
            this.key = key;
            this.walPayload = walPayload;
            this.value = value;
        }

        long stateBytes() {
            return (long) key.length + (value == null ? 0L : value.length);
        }
    }

    /** Encodes a logical WAL row; the envelope is borrowed until the next envelope encoding. */
    CompactedRow encodeDataWalRow(short schemaId, InternalRow logicalRow) {
        CompactedRow row = encoding(KvNamespace.DATA, schemaId).toCompactedRow(logicalRow);
        byte[] payload = new byte[row.getSizeInBytes()];
        row.copyTo(payload, 0);
        return encodeWalEnvelope(KvNamespace.DATA, payload);
    }

    /** Returns an envelope borrowed until the next envelope encoding. */
    CompactedRow encodeWalEnvelope(KvNamespace namespace, byte[] payload) {
        envelopeEncoder.startNewRow();
        envelopeEncoder.encodeField(0, namespace.id());
        envelopeEncoder.encodeField(1, payload);
        return envelopeEncoder.finishRow();
    }

    /** Decodes a WAL envelope; the returned row is backed by its payload bytes. */
    Decoded decodeWalEnvelope(InternalRow envelope, short dataSchemaId) {
        KvNamespace namespace = KvNamespace.fromId(envelope.getByte(0));
        byte[] payload = envelope.getBytes(1);
        int header = namespace == KvNamespace.DATA ? 0 : Short.BYTES;
        checkArgument(payload.length >= header, "Missing system schema id");
        short id =
                header == 0
                        ? dataSchemaId
                        : KvValueLayout.PLAIN.readSchemaId(MemorySegment.wrap(payload));
        Encoding encoding = encoding(namespace, id);
        CompactedRow row = new CompactedRow(encoding.types.length, encoding.deserializer);
        row.pointTo(MemorySegment.wrap(payload), header, payload.length - header);
        return new Decoded(namespace, id, row);
    }

    /** A fixed outer type; inner DATA and system schemas are resolved independently. */
    LogRecordBatch.ReadContext readContext() {
        return WAL_READ_CONTEXT;
    }

    private Encoding encoding(KvNamespace namespace, int schemaId) {
        int identity = ((namespace.id() & 0xff) << 16) | (schemaId & 0xffff);
        return encodings.computeIfAbsent(
                identity,
                ignored ->
                        new Encoding(
                                namespace == KvNamespace.DATA
                                        ? schemas.getSchema(schemaId)
                                        : namespace.schema((short) schemaId)));
    }

    static final class Decoded {
        final KvNamespace namespace;
        final short schemaId;
        final CompactedRow row;

        Decoded(KvNamespace namespace, short schemaId, CompactedRow row) {
            this.namespace = namespace;
            this.schemaId = schemaId;
            this.row = row;
        }
    }

    private static final class Encoding {
        final DataType[] types;
        final int[] primaryKeyIndexes;
        final InternalRow.FieldGetter[] getters;
        final CompactedKeyEncoder keys;
        final CompactedRowEncoder rowEncoder;
        final CompactedRowDeserializer deserializer;

        Encoding(Schema schema) {
            types = schema.getRowType().getChildren().toArray(new DataType[0]);
            primaryKeyIndexes = schema.getPrimaryKeyIndexes();
            DataType[] nullable =
                    Arrays.stream(types).map(t -> t.copy(true)).toArray(DataType[]::new);
            getters = InternalRow.createFieldGetters(RowType.of(nullable));
            keys =
                    CompactedKeyEncoder.createKeyEncoder(
                            schema.getRowType(), schema.getPrimaryKeyColumnNames());
            rowEncoder = new CompactedRowEncoder(nullable);
            deserializer = new CompactedRowDeserializer(nullable);
        }

        byte[] physicalKey(KvNamespace namespace, InternalRow row) {
            return KvKeyLayout.NAMESPACED.encode(namespace, keys.encodeKey(row));
        }

        CompactedRow toCompactedRow(InternalRow row) {
            if (row instanceof CompactedRow) {
                return (CompactedRow) row;
            }
            rowEncoder.startNewRow();
            for (int i = 0; i < getters.length; i++) {
                rowEncoder.encodeField(i, getters[i].getFieldOrNull(row));
            }
            return rowEncoder.finishRow();
        }
    }
}
