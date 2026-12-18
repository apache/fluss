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

package org.apache.fluss.row.encode;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.InternalRow.FieldGetter;
import org.apache.fluss.row.compacted.NullableCompactedKeyDecoder;
import org.apache.fluss.row.decode.CompactedKeyDecoder;
import org.apache.fluss.row.decode.CompactedRowDecoder;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.ToLongFunction;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Immutable per-schema plans shared by a table's key-excluded value encoders and decoders. */
@Internal
public final class KeyExcludedValueCodec {
    private final SchemaGetter schemaGetter;
    private final KvKeyLayout keyLayout;
    private final KvValueLayout layout;
    private final List<String> physicalPrimaryKeys;
    private final Map<Short, Plan> plans = new ConcurrentHashMap<>();

    /** Creates a codec for the persisted layouts of the given table. */
    public static KeyExcludedValueCodec create(TableInfo tableInfo, SchemaGetter schemaGetter) {
        checkArgument(tableInfo.hasPrimaryKey(), "KEY_EXCLUDED requires a primary key.");
        checkArgument(
                tableInfo.getTableConfig().getKvFormat() == KvFormat.COMPACTED,
                "KEY_EXCLUDED requires COMPACTED values.");
        checkArgument(
                !tableInfo.getTableConfig().getDataLakeFormat().isPresent(),
                "KEY_EXCLUDED does not support lake tables.");
        return new KeyExcludedValueCodec(
                schemaGetter,
                KvValueLayout.fromTableConfig(tableInfo.getTableConfig()),
                tableInfo.getPhysicalPrimaryKeys(),
                tableInfo.getTableConfig().getKvKeyLayout());
    }

    /** Creates a codec from an explicit schema getter and persisted layouts. */
    public static KeyExcludedValueCodec create(
            SchemaGetter schemaGetter,
            KvValueLayout layout,
            List<String> physicalPrimaryKeys,
            KvKeyLayout keyLayout) {
        return new KeyExcludedValueCodec(schemaGetter, layout, physicalPrimaryKeys, keyLayout);
    }

    KeyExcludedValueCodec(
            SchemaGetter schemaGetter, KvValueLayout layout, List<String> physicalPrimaryKeys) {
        this(schemaGetter, layout, physicalPrimaryKeys, KvKeyLayout.PLAIN);
    }

    KeyExcludedValueCodec(
            SchemaGetter schemaGetter,
            KvValueLayout layout,
            List<String> physicalPrimaryKeys,
            KvKeyLayout keyLayout) {
        this.keyLayout = keyLayout;
        this.schemaGetter = schemaGetter;
        this.layout = layout;
        this.physicalPrimaryKeys = new ArrayList<>(physicalPrimaryKeys);
    }

    /** Creates mutable reconstruction state for one read session. */
    public Decoder newDecoder() {
        return new Decoder();
    }

    /** Creates mutable projection state for one writer. */
    public Encoder newEncoder(@Nullable ToLongFunction<BinaryRow> valueTagProvider) {
        checkArgument(
                layout.hasValueTag() == (valueTagProvider != null),
                "Tagged layouts require a value tag provider; plain layouts do not accept one.");
        return new Encoder(valueTagProvider);
    }

    private Plan plan(short schemaId) {
        return plans.computeIfAbsent(
                schemaId,
                id -> new Plan(schemaGetter.getSchema(id).getRowType(), physicalPrimaryKeys));
    }

    @FunctionalInterface
    private interface KeySliceDecoder {
        InternalRow decode(MemorySegment segment, int offset, int sizeInBytes);
    }

    private static final class Plan {
        private final DataType[] rowTypes;
        private final DataType[] valueTypes;
        private final int[] keyIndexByRowField;
        private final FieldGetter[] projectionGetters;
        private final FieldGetter[] reconstructionGetters;
        private final KeySliceDecoder keyDecoder;
        @Nullable private final CompactedRowDecoder valueDecoder;

        private Plan(RowType rowType, List<String> keys) {
            rowTypes = rowType.getChildren().toArray(new DataType[0]);
            keyIndexByRowField = new int[rowTypes.length];
            Arrays.fill(keyIndexByRowField, -1);
            boolean hasNullableKey = false;
            for (int i = 0; i < keys.size(); i++) {
                int position = rowType.getFieldIndex(keys.get(i));
                checkArgument(
                        position >= 0 && keyIndexByRowField[position] < 0,
                        "Physical primary key fields must exist and be distinct.");
                keyIndexByRowField[position] = i;
                hasNullableKey |= rowTypes[position].isNullable();
            }
            valueTypes = new DataType[rowTypes.length - keys.size()];
            projectionGetters = new FieldGetter[valueTypes.length];
            reconstructionGetters = new FieldGetter[rowTypes.length];
            int valuePosition = 0;
            for (int i = 0; i < rowTypes.length; i++) {
                int keyPosition = keyIndexByRowField[i];
                reconstructionGetters[i] =
                        InternalRow.createFieldGetter(
                                rowTypes[i], keyPosition >= 0 ? keyPosition : valuePosition);
                if (keyPosition < 0) {
                    projectionGetters[valuePosition] =
                            InternalRow.createFieldGetter(rowTypes[i], i);
                    valueTypes[valuePosition++] = rowTypes[i];
                }
            }
            keyDecoder =
                    hasNullableKey
                            ? new NullableCompactedKeyDecoder(rowType, keys)::decodeKey
                            : CompactedKeyDecoder.createKeyDecoder(rowType, keys)::decodeKey;
            valueDecoder = valueTypes.length == 0 ? null : new CompactedRowDecoder(valueTypes);
        }

        private BinaryRow project(InternalRow row, RowEncoder encoder) {
            encoder.startNewRow();
            for (int i = 0; i < projectionGetters.length; i++) {
                encoder.encodeField(i, projectionGetters[i].getFieldOrNull(row));
            }
            return encoder.finishRow();
        }

        private BinaryRow reconstruct(
                MemorySegment keySegment,
                int keyOffset,
                int keyLen,
                MemorySegment valueSegment,
                int payloadOffset,
                int payloadLen,
                RowEncoder encoder) {
            InternalRow keyRow = keyDecoder.decode(keySegment, keyOffset, keyLen);
            InternalRow value;
            if (valueDecoder == null) {
                checkArgument(
                        payloadLen == 0,
                        "Expected empty value payload for all-key row, but got %s bytes.",
                        payloadLen);
                value = null;
            } else {
                value = valueDecoder.decode(valueSegment, payloadOffset, payloadLen);
            }
            encoder.startNewRow();
            for (int i = 0; i < rowTypes.length; i++) {
                encoder.encodeField(
                        i,
                        reconstructionGetters[i].getFieldOrNull(
                                keyIndexByRowField[i] >= 0 ? keyRow : value));
            }
            return encoder.finishRow();
        }
    }

    /** Decodes into a reusable row buffer; consume the result before the next decode. */
    @NotThreadSafe
    public final class Decoder {
        private final Map<Short, CompactedRowEncoder> rowEncoders = new HashMap<>();

        /** Restores the complete logical row from its key and stored value. */
        public BinaryValue decode(byte[] physicalKey, byte[] rawValue) {
            return decode(KvNamespace.DATA, physicalKey, rawValue);
        }

        /** Restores a complete logical row from an explicitly identified namespace. */
        public BinaryValue decode(KvNamespace namespace, byte[] physicalKey, byte[] rawValue) {
            int keyOffset;
            if (namespace == KvNamespace.DATA) {
                keyOffset = keyLayout.dataKeyOffset(physicalKey);
            } else {
                checkArgument(
                        keyLayout == KvKeyLayout.NAMESPACED
                                && physicalKey.length > 0
                                && physicalKey[0] == namespace.id(),
                        "Physical key does not match namespace %s.",
                        namespace);
                keyOffset = 1;
            }
            MemorySegment segment = MemorySegment.wrap(rawValue);
            short schemaId = layout.readSchemaId(segment);
            Plan plan = plan(schemaId);
            CompactedRowEncoder encoder =
                    rowEncoders.computeIfAbsent(
                            schemaId, id -> new CompactedRowEncoder(plan.rowTypes));
            return new BinaryValue(
                    schemaId,
                    plan.reconstruct(
                            MemorySegment.wrap(physicalKey),
                            keyOffset,
                            physicalKey.length - keyOffset,
                            segment,
                            layout.rowPayloadOffset(),
                            layout.rowPayloadLength(rawValue.length),
                            encoder));
        }
    }

    /** Encodes projected values with writer-owned, per-schema mutable state. */
    @NotThreadSafe
    public final class Encoder {
        private final Map<Short, CompactedRowEncoder> payloadEncoders = new HashMap<>();
        private final ValueEncoder valueEncoder = ValueEncoder.forLayout(layout);
        @Nullable private final ToLongFunction<BinaryRow> valueTagProvider;

        private Encoder(@Nullable ToLongFunction<BinaryRow> valueTagProvider) {
            this.valueTagProvider = valueTagProvider;
        }

        public byte[] encode(BinaryValue value) {
            Plan plan = plan(value.schemaId);
            if (plan.valueTypes.length == 0) {
                byte[] encoded = new byte[layout.rowPayloadOffset()];
                layout.writeSchemaId(encoded, value.schemaId);
                if (valueTagProvider != null) {
                    layout.writeValueTag(encoded, valueTagProvider.applyAsLong(value.row));
                }
                return encoded;
            }
            CompactedRowEncoder encoder =
                    payloadEncoders.computeIfAbsent(
                            value.schemaId, id -> new CompactedRowEncoder(plan.valueTypes));
            BinaryValue projected =
                    new BinaryValue(value.schemaId, plan.project(value.row, encoder));
            return valueTagProvider == null
                    ? valueEncoder.encodeValue(projected)
                    : valueEncoder.encodeValue(projected, valueTagProvider.applyAsLong(value.row));
        }
    }
}
