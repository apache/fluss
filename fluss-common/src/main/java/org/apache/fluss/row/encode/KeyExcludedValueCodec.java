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
    private final KvValueLayout layout;
    private final List<String> physicalPrimaryKeys;
    private final Map<Short, Plan> plans = new ConcurrentHashMap<>();

    public KeyExcludedValueCodec(TableInfo tableInfo, SchemaGetter schemaGetter) {
        this(
                schemaGetter,
                KvValueLayout.fromTableConfig(tableInfo.getTableConfig()),
                tableInfo.getPhysicalPrimaryKeys());
        checkArgument(tableInfo.hasPrimaryKey(), "KEY_EXCLUDED requires a primary key.");
        checkArgument(
                tableInfo.getTableConfig().getKvFormat() == KvFormat.COMPACTED,
                "KEY_EXCLUDED requires COMPACTED values.");
        checkArgument(
                !tableInfo.getTableConfig().getDataLakeFormat().isPresent(),
                "KEY_EXCLUDED does not support lake tables.");
    }

    public KeyExcludedValueCodec(
            SchemaGetter schemaGetter, KvValueLayout layout, List<String> physicalPrimaryKeys) {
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

    private static final class Plan {
        private final DataType[] rowTypes;
        private final DataType[] valueTypes;
        private final int[] keyIndexByRowField;
        private final FieldGetter[] projectionGetters;
        private final FieldGetter[] reconstructionGetters;
        private final CompactedKeyDecoder keyDecoder;
        private final CompactedRowDecoder valueDecoder;

        private Plan(RowType rowType, List<String> keys) {
            rowTypes = rowType.getChildren().toArray(new DataType[0]);
            keyIndexByRowField = new int[rowTypes.length];
            Arrays.fill(keyIndexByRowField, -1);
            for (int i = 0; i < keys.size(); i++) {
                int position = rowType.getFieldIndex(keys.get(i));
                checkArgument(
                        position >= 0 && keyIndexByRowField[position] < 0,
                        "Physical primary key fields must exist and be distinct.");
                keyIndexByRowField[position] = i;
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
            keyDecoder = CompactedKeyDecoder.createKeyDecoder(rowType, keys);
            valueDecoder = new CompactedRowDecoder(valueTypes);
        }

        private BinaryRow project(InternalRow row, RowEncoder encoder) {
            encoder.startNewRow();
            for (int i = 0; i < projectionGetters.length; i++) {
                encoder.encodeField(i, projectionGetters[i].getFieldOrNull(row));
            }
            return encoder.finishRow();
        }

        private BinaryRow reconstruct(
                byte[] key,
                MemorySegment seg,
                int payloadOffset,
                int payloadLen,
                RowEncoder encoder) {
            InternalRow keyRow = keyDecoder.decodeKey(key);
            InternalRow value = valueDecoder.decode(seg, payloadOffset, payloadLen);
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

        public BinaryValue decode(byte[] key, byte[] storedValue) {
            MemorySegment segment = MemorySegment.wrap(storedValue);
            short schemaId = layout.readSchemaId(segment);
            Plan plan = plan(schemaId);
            CompactedRowEncoder encoder =
                    rowEncoders.computeIfAbsent(
                            schemaId, id -> new CompactedRowEncoder(plan.rowTypes));
            return new BinaryValue(
                    schemaId,
                    plan.reconstruct(
                            key,
                            segment,
                            layout.rowPayloadOffset(),
                            layout.rowPayloadLength(storedValue.length),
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
