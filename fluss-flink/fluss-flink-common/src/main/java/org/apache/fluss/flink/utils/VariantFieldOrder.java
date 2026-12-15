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

package org.apache.fluss.flink.utils;

import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.types.variant.VariantUtil;
import org.apache.fluss.utils.ByteArraySlice;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Adapts object layouts between Fluss and the native Variant encoding in Flink 2.2 and 2.3. */
public final class VariantFieldOrder {
    private final byte[] source;
    private final String[] names;
    private byte[] result;

    private VariantFieldOrder(byte[] metadata, byte[] source) {
        this.source = source;
        this.result = source;
        this.names = new String[VariantUtil.metadataDictSize(metadata)];
        for (int i = 0; i < names.length; i++) {
            names[i] = VariantUtil.metadataFieldName(metadata, i);
        }
    }

    /**
     * Normalizes the root object's layout for shredding, retaining the dictionary and each child's
     * encoded bytes. Other values and already canonical objects are reused without copying.
     */
    public static Variant toFluss(Variant variant) {
        byte[] value = variant.value();
        byte[] metadata = variant.metadata();
        if (!variant.isObject() || VariantUtil.hasCanonicalObjectLayout(metadata, value)) {
            return variant;
        }
        // Flink may retain JSON input order in the payload even when its field index is sorted.
        // Normalize at the connector boundary so storage can still reconstruct its input exactly.
        int size = VariantUtil.objectSize(value, 0);
        List<Integer> ids = new ArrayList<>(size);
        List<ByteArraySlice> values = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            ids.add(VariantUtil.objectFieldId(value, 0, i));
            int offset = VariantUtil.objectFieldValueOffset(value, 0, i);
            values.add(ByteArraySlice.wrap(value, offset, VariantUtil.valueSize(value, offset)));
        }
        return new Variant(metadata, VariantUtil.encodeObject(metadata, ids, values));
    }

    /**
     * Returns Flink-compatible value bytes, copying only if an object index needs reordering.
     * Scalar encodings, dictionary IDs, physical field offsets and input buffers are preserved.
     */
    public static byte[] toFlink(Variant variant) {
        byte[] value = variant.value();
        byte[] metadata = variant.metadata();
        if (!variant.isObject() && !variant.isArray()) {
            return value;
        }
        // UTF-8 and UTF-16 differ only for supplementary characters versus high BMP characters.
        // Scanning raw bytes avoids decoding dictionary strings for the usual ASCII/BMP case.
        int width = ((metadata[0] & 0xFF) >>> 6) + 1;
        int strings = 1 + width + (VariantUtil.metadataDictSize(metadata) + 1) * width;
        for (int i = strings; i < metadata.length; i++) {
            byte b = metadata[i];
            if ((b & 0xF8) == 0xF0) {
                VariantFieldOrder order = new VariantFieldOrder(metadata, value);
                order.reorder(0);
                return order.result;
            }
        }
        return value;
    }

    private void reorder(int offset) {
        int type = VariantUtil.basicType(source, offset);
        if (type == VariantUtil.BASIC_TYPE_ARRAY) {
            int size = VariantUtil.arraySize(source, offset);
            for (int i = 0; i < size; i++) {
                reorder(VariantUtil.arrayElementOffset(source, offset, i));
            }
        } else if (type == VariantUtil.BASIC_TYPE_OBJECT) {
            int size = VariantUtil.objectSize(source, offset);
            boolean sorted = true;
            String previous = null;
            for (int i = 0; i < size; i++) {
                String name = names[VariantUtil.objectFieldId(source, offset, i)];
                sorted &= previous == null || previous.compareTo(name) <= 0;
                previous = name;
                reorder(VariantUtil.objectFieldValueOffset(source, offset, i));
            }
            if (sorted) {
                return;
            }
            Integer[] indices = new Integer[size];
            for (int i = 0; i < size; i++) {
                indices[i] = i;
            }
            Arrays.sort(
                    indices,
                    (a, b) ->
                            names[VariantUtil.objectFieldId(source, offset, a)].compareTo(
                                    names[VariantUtil.objectFieldId(source, offset, b)]));
            if (result == source) {
                result = source.clone();
            }
            int info = (source[offset] & 0xFF) >>> 2;
            int idWidth = ((info >>> 2) & 3) + 1;
            int offsetWidth = (info & 3) + 1;
            int ids = offset + 1 + ((info & 0x10) == 0 ? 1 : 4);
            int offsets = ids + size * idWidth;
            for (int i = 0; i < size; i++) {
                System.arraycopy(
                        source, ids + indices[i] * idWidth, result, ids + i * idWidth, idWidth);
                System.arraycopy(
                        source,
                        offsets + indices[i] * offsetWidth,
                        result,
                        offsets + i * offsetWidth,
                        offsetWidth);
            }
        }
    }
}
