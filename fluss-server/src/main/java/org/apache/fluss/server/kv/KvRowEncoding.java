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

import org.apache.fluss.config.TableConfig;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.row.BinaryRow.BinaryRowFormat;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.KvValueProjection;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.row.serializer.RowSerializer;
import org.apache.fluss.types.DataType;

import javax.annotation.Nullable;

/** Mutable schema-bound KV encoding state, owned by one writer batch or recovery helper. */
final class KvRowEncoding {
    private final KeyEncoder keys;
    @Nullable private final RowSerializer rowSerializer;
    private final ValueEncoder values;
    private final boolean keyExcluded;

    KvRowEncoding(Schema schema, TableConfig config, KvFormat format) {
        keys =
                KeyEncoder.ofPrimaryKeyEncoder(
                        schema.getRowType(),
                        schema.getPrimaryKey().get().getColumnNames(),
                        config,
                        true);
        keyExcluded = config.getKvValueEncoding() == KvValueEncoding.KEY_EXCLUDED;
        rowSerializer =
                keyExcluded
                        ? null
                        : new RowSerializer(
                                schema.getRowType().getChildren().toArray(new DataType[0]),
                                format == KvFormat.COMPACTED
                                        ? BinaryRowFormat.COMPACTED
                                        : BinaryRowFormat.INDEXED);
        KvValueLayout layout = KvValueLayout.fromTableConfig(config);
        values =
                keyExcluded
                        ? ValueEncoder.forProjection(
                                layout,
                                new KvValueProjection(
                                        schema.getRowType(),
                                        schema.getPrimaryKey().get().getColumnNames()),
                                null)
                        : ValueEncoder.forLayout(layout);
    }

    byte[] encodeValue(InternalRow row, short schemaId) {
        return keyExcluded
                ? values.encodeProjectedRow(schemaId, row)
                : values.encodeValue(new BinaryValue(schemaId, rowSerializer.toBinaryRow(row)));
    }

    byte[] encodeKey(InternalRow row) {
        return keys.encodeKey(row);
    }
}
