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

import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.decode.KeyDecoder;
import org.apache.fluss.row.decode.RowDecoder;
import org.apache.fluss.types.DataType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Decodes a schema id and {@link BinaryRow} from bytes described by a {@link KvValueLayout}. */
public class ValueDecoder {

    private final Map<Short, RowDecoder> rowDecoders;
    private final SchemaGetter schemaGetter;
    private final KvFormat kvFormat;
    private final KvValueLayout kvValueLayout;
    private final KvValueEncoding valueEncoding;
    private final List<String> physicalPrimaryKeys;
    private final short kvFormatVersion;
    private final boolean defaultBucketKey;
    private final Map<Short, Reconstruction> reconstructions;

    /** Creates a decoder using the table's persisted value and physical-key encoding. */
    public ValueDecoder(TableInfo tableInfo, SchemaGetter schemaGetter) {
        this(
                schemaGetter,
                tableInfo.getTableConfig().getKvFormat(),
                KvValueLayout.fromTableConfig(tableInfo.getTableConfig()),
                tableInfo.getTableConfig().getKvValueEncoding(),
                tableInfo.getPhysicalPrimaryKeys(),
                tableInfo.getTableConfig().getKvFormatVersion().orElse(1).shortValue(),
                tableInfo.isDefaultBucketKey());
    }

    /** Creates a decoder for the plain KV value layout. */
    public ValueDecoder(SchemaGetter schemaGetter, KvFormat kvFormat) {
        this(schemaGetter, kvFormat, KvValueLayout.PLAIN);
    }

    public ValueDecoder(SchemaGetter schemaGetter, KvFormat kvFormat, KvValueLayout kvValueLayout) {
        this(
                schemaGetter,
                kvFormat,
                kvValueLayout,
                KvValueEncoding.FULL_ROW,
                Collections.emptyList(),
                (short) 2,
                true);
    }

    /**
     * Creates a decoder for the configured value fields. KEY_EXCLUDED decoders own mutable,
     * schema-bound reconstruction state and must belong to one writer, lookup or scanner. Physical
     * key field names must follow the table's actual physical primary-key order.
     */
    public ValueDecoder(
            SchemaGetter schemaGetter,
            KvFormat kvFormat,
            KvValueLayout kvValueLayout,
            KvValueEncoding valueEncoding,
            List<String> physicalPrimaryKeys,
            short kvFormatVersion,
            boolean defaultBucketKey) {
        checkArgument(
                valueEncoding != KvValueEncoding.KEY_EXCLUDED || kvFormat == KvFormat.COMPACTED,
                "KEY_EXCLUDED requires COMPACTED KV format.");
        this.valueEncoding = checkNotNull(valueEncoding);
        this.physicalPrimaryKeys =
                valueEncoding == KvValueEncoding.KEY_EXCLUDED
                        ? new ArrayList<>(physicalPrimaryKeys)
                        : Collections.emptyList();
        this.reconstructions =
                valueEncoding == KvValueEncoding.KEY_EXCLUDED
                        ? new HashMap<>()
                        : Collections.emptyMap();
        this.kvFormatVersion = kvFormatVersion;
        this.defaultBucketKey = defaultBucketKey;
        this.rowDecoders = new ConcurrentHashMap<>();
        this.schemaGetter = schemaGetter;
        this.kvFormat = kvFormat;
        this.kvValueLayout = kvValueLayout;
    }

    /** Decode the value bytes and return the schema id and the row encoded in the value bytes. */
    public BinaryValue decodeValue(byte[] valueBytes) {
        checkState(
                valueEncoding == KvValueEncoding.FULL_ROW,
                "KEY_EXCLUDED values require their logical key.");
        MemorySegment memorySegment = MemorySegment.wrap(valueBytes);
        short schemaId = kvValueLayout.readSchemaId(memorySegment);

        RowDecoder rowDecoder =
                rowDecoders.computeIfAbsent(
                        schemaId,
                        (id) -> {
                            Schema schema = schemaGetter.getSchema(schemaId);
                            return RowDecoder.create(
                                    kvFormat,
                                    schema.getRowType().getChildren().toArray(new DataType[0]));
                        });

        BinaryRow row =
                rowDecoder.decode(
                        memorySegment,
                        kvValueLayout.rowPayloadOffset(),
                        kvValueLayout.rowPayloadLength(valueBytes.length));
        return new BinaryValue(schemaId, row);
    }

    /** Restores a complete row from a logical (namespace-stripped) key and stored value. */
    public BinaryValue decodeValue(byte[] logicalKey, byte[] valueBytes) {
        if (valueEncoding == KvValueEncoding.FULL_ROW) {
            return decodeValue(valueBytes);
        }
        MemorySegment segment = MemorySegment.wrap(valueBytes);
        short schemaId = kvValueLayout.readSchemaId(segment);
        Reconstruction state =
                reconstructions.computeIfAbsent(schemaId, this::createReconstruction);
        InternalRow key = state.keyDecoder.decodeKey(checkNotNull(logicalKey));
        BinaryRow value =
                state.valueDecoder.decode(
                        segment,
                        kvValueLayout.rowPayloadOffset(),
                        kvValueLayout.rowPayloadLength(valueBytes.length));
        state.projection.reconstruct(key, value, state.rowEncoder);
        // The result must survive the next decode on this owner.
        return new BinaryValue(schemaId, state.rowEncoder.finishRow().copy());
    }

    private Reconstruction createReconstruction(short schemaId) {
        Schema schema = schemaGetter.getSchema(schemaId);
        KvValueProjection projection =
                new KvValueProjection(schema.getRowType(), physicalPrimaryKeys);
        return new Reconstruction(
                projection,
                KeyDecoder.ofPrimaryKeyDecoder(
                        schema.getRowType(),
                        physicalPrimaryKeys,
                        kvFormatVersion,
                        null,
                        defaultBucketKey));
    }

    private static final class Reconstruction {
        private final KvValueProjection projection;
        private final KeyDecoder keyDecoder;
        private final RowDecoder valueDecoder;
        private final RowEncoder rowEncoder;

        private Reconstruction(KvValueProjection projection, KeyDecoder keyDecoder) {
            this.projection = projection;
            this.keyDecoder = keyDecoder;
            this.valueDecoder = RowDecoder.create(KvFormat.COMPACTED, projection.valueTypes());
            this.rowEncoder = RowEncoder.create(KvFormat.COMPACTED, projection.rowTypes());
        }
    }
}
