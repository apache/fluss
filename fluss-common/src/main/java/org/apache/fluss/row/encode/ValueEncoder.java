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

import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;

import javax.annotation.Nullable;

import java.util.function.ToLongFunction;

import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/** An encoder to encode {@link BinaryRow} with a schema id as value to be stored in kv store. */
public final class ValueEncoder {

    private static final ValueEncoder PLAIN_ENCODER = new ValueEncoder(KvValueLayout.PLAIN, null);

    private final KvValueLayout kvValueLayout;
    @Nullable private final KvValueProjection projection;
    @Nullable private final RowEncoder payloadEncoder;

    /**
     * Generates tags for {@link #encodeValue(BinaryValue)}. {@code null} for plain values or when
     * callers supply each tag to {@link #encodeValue(BinaryValue, long)}.
     */
    @Nullable private final ToLongFunction<BinaryRow> valueTagProvider;

    private ValueEncoder(
            KvValueLayout kvValueLayout, @Nullable ToLongFunction<BinaryRow> valueTagProvider) {
        this(kvValueLayout, valueTagProvider, null);
    }

    private ValueEncoder(
            KvValueLayout kvValueLayout,
            @Nullable ToLongFunction<BinaryRow> valueTagProvider,
            @Nullable KvValueProjection projection) {
        this.kvValueLayout = kvValueLayout;
        this.valueTagProvider = valueTagProvider;
        this.projection = projection;
        this.payloadEncoder =
                projection == null ? null : new CompactedRowEncoder(projection.valueTypes());
    }

    /**
     * Returns an encoder for the given layout. Tagged values must supply their tag to {@link
     * #encodeValue(BinaryValue, long)}.
     */
    public static ValueEncoder forLayout(KvValueLayout kvValueLayout) {
        checkNotNull(kvValueLayout, "kvValueLayout must not be null.");
        return kvValueLayout == KvValueLayout.PLAIN
                ? PLAIN_ENCODER
                : new ValueEncoder(kvValueLayout, null);
    }

    /** Returns an encoder for a layout with an internal value tag. */
    public static ValueEncoder forLayout(
            KvValueLayout kvValueLayout, ToLongFunction<BinaryRow> valueTagProvider) {
        checkNotNull(kvValueLayout, "kvValueLayout must not be null.");
        checkNotNull(valueTagProvider, "valueTagProvider must not be null.");
        if (!kvValueLayout.hasValueTag()) {
            throw new IllegalArgumentException(
                    "A value tag provider is not supported for this KV value layout.");
        }
        return new ValueEncoder(kvValueLayout, valueTagProvider);
    }

    /**
     * Creates a schema-bound KEY_EXCLUDED encoder. Mutable encoding state belongs to its writer;
     * callers must not share it between concurrent writes. Tags are computed on the full row.
     */
    public static ValueEncoder forProjection(
            KvValueLayout layout,
            KvValueProjection projection,
            @Nullable ToLongFunction<BinaryRow> valueTagProvider) {
        checkNotNull(layout, "layout must not be null.");
        checkNotNull(projection, "projection must not be null.");
        if (!layout.hasValueTag() && valueTagProvider != null) {
            throw new IllegalArgumentException("A value tag provider requires a tagged layout.");
        }
        return new ValueEncoder(layout, valueTagProvider, projection);
    }

    /** Returns whether this encoder writes an internal value tag before the row bytes. */
    public boolean hasValueTag() {
        return kvValueLayout.hasValueTag();
    }

    /**
     * Encodes a binary value using the layout bound to this encoder.
     *
     * <p>For tagged layouts, this method requires a value tag provider supplied when creating the
     * encoder. Callers supplying tags explicitly must use {@link #encodeValue(BinaryValue, long)}.
     *
     * @throws IllegalStateException if the layout is tagged and no value tag provider was supplied
     */
    public byte[] encodeValue(BinaryValue value) {
        if (kvValueLayout.hasValueTag()) {
            checkState(
                    valueTagProvider != null,
                    "An explicit value tag is required for this KV value encoder.");
            return encodeValue(value, valueTagProvider.applyAsLong(value.row));
        }
        return encodeValueBody(value);
    }

    /** Encodes a binary value with the supplied opaque value tag. */
    public byte[] encodeValue(BinaryValue value, long valueTag) {
        checkState(
                kvValueLayout.hasValueTag(),
                "An explicit value tag is not supported for this KV value layout.");
        byte[] values = encodeValueBody(value);
        kvValueLayout.writeValueTag(values, valueTag);
        return values;
    }

    /** Encodes a logical row directly with this schema-bound projection and no value tag. */
    public byte[] encodeProjectedRow(short schemaId, InternalRow row) {
        checkState(!kvValueLayout.hasValueTag(), "An explicit value tag is required.");
        return encodeProjectedBody(schemaId, row);
    }

    private byte[] encodeProjectedBody(short schemaId, InternalRow row) {
        checkState(projection != null, "This KV value encoder does not have a projection.");
        projection.project(row, payloadEncoder);
        return encodeBinaryRow(schemaId, payloadEncoder.finishRow());
    }

    private byte[] encodeValueBody(BinaryValue value) {
        BinaryRow row = value.row;
        if (projection != null) {
            projection.project(row, payloadEncoder);
            row = payloadEncoder.finishRow();
        }
        return encodeBinaryRow(value.schemaId, row);
    }

    private byte[] encodeBinaryRow(short schemaId, BinaryRow row) {
        int rowPayloadOffset = kvValueLayout.rowPayloadOffset();
        byte[] values = new byte[rowPayloadOffset + row.getSizeInBytes()];
        kvValueLayout.writeSchemaId(values, schemaId);
        row.copyTo(values, rowPayloadOffset);
        return values;
    }

    /** Encodes a plain binary value for callers that do not select a layout explicitly. */
    public static byte[] encodeValue(short schemaId, BinaryRow row) {
        return PLAIN_ENCODER.encodeValue(new BinaryValue(schemaId, row));
    }
}
