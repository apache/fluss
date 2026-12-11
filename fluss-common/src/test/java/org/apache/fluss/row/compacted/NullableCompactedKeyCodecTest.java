/*
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements.
 * See the NOTICE file distributed with this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License. You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software distributed under the License is
 * distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and limitations under the License.
 */

package org.apache.fluss.row.compacted;

import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.decode.CompactedKeyDecoder;
import org.apache.fluss.row.decode.KeyDecoder;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.indexed.IndexedRow;
import org.apache.fluss.row.indexed.IndexedRowWriter;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.function.BiFunction;

import static org.apache.fluss.shaded.guava32.com.google.common.base.Strings.repeat;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.types.DataTypes.BOOLEAN;
import static org.apache.fluss.types.DataTypes.BYTES;
import static org.apache.fluss.types.DataTypes.INT;
import static org.apache.fluss.types.DataTypes.STRING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests nullable key markers, compatibility and required-field validation. */
class NullableCompactedKeyCodecTest {
    @Test
    void testNullableKeyBytesPrefixesAndLegacyCompatibility() {
        DataType[] types = {INT().copy(false), STRING(), INT().copy(false)};
        RowType type = RowType.of(types, new String[] {"id", "b", "a"});
        List<String> keys = Arrays.asList("a", "b", "id");
        KeyEncoder encoder = new NullableCompactedKeyEncoder(type, keys);
        NullableCompactedKeyDecoder decoder = new NullableCompactedKeyDecoder(type, keys);
        InternalRow nullRow = row(42, null, 7);
        byte[] nullKey = encoder.encodeKey(nullRow);
        byte[] emptyKey = encoder.encodeKey(row(42, "", 7));
        assertThat(nullKey).containsExactly(7, 0, 42);
        assertThat(emptyKey).containsExactly(7, 1, 0, 42);
        assertThat(decoder.decodeKey(nullKey)).isEqualTo(row(7, null, 42));
        assertThat(decoder.decodeKey(emptyKey)).isEqualTo(row(7, "", 42));
        assertThat(
                        decoder.decodeKey(
                                MemorySegment.wrap(new byte[] {0x7f, 7, 1, 0, 42, 0x7e}), 1, 4))
                .isEqualTo(row(7, "", 42));
        for (int size = 1; size <= 2; size++) {
            KeyEncoder prefix = new NullableCompactedKeyEncoder(type, keys.subList(0, size));
            assertThat(nullKey).startsWith(prefix.encodeKey(nullRow));
            assertThat(emptyKey).startsWith(prefix.encodeKey(row(42, "", 7)));
        }
        assertThat(Arrays.copyOf(emptyKey, 2)).isNotEqualTo(new byte[] {7, 0});
        KeyEncoder legacy = CompactedKeyEncoder.createKeyEncoder(type, keys);
        assertThat(legacy.encodeKey(row(42, "", 7))).isEqualTo(nullKey);
        assertThat(CompactedKeyDecoder.createKeyDecoder(type, keys).decodeKey(nullKey))
                .isEqualTo(row(7, "", 42));
        assertThatThrownBy(() -> legacy.encodeKey(nullRow))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Null value is not allowed");
    }

    @Test
    void testDistinguishesNullFromZeroFalseEmptyAndNegativeValues() {
        DataType[] types = {BOOLEAN(), INT(), BYTES(), STRING()};
        RowType type = RowType.of(types, new String[] {"bool", "num", "raw", "str"});
        List<String> keys = type.getFieldNames();
        KeyEncoder encoder = new NullableCompactedKeyEncoder(type, keys);
        NullableCompactedKeyDecoder decoder = new NullableCompactedKeyDecoder(type, keys);
        InternalRow nulls = row((Object) null, null, null, null);
        assertThat(encoder.encodeKey(nulls)).containsExactly(0, 0, 0, 0);
        InternalRow zero = row(false, 0, new byte[0], "");
        assertThat(encoder.encodeKey(zero)).containsExactly(1, 0, 1, 0, 1, 0, 1, 0);
        for (InternalRow input : Arrays.asList(nulls, zero, row(false, -98765, new byte[0], ""))) {
            byte[] bytes = encoder.encodeKey(input);
            assertThat(decoder.decodeKey(bytes)).isEqualTo(input);
            for (int size = 1; size <= keys.size(); size++) {
                KeyEncoder prefix = new NullableCompactedKeyEncoder(type, keys.subList(0, size));
                assertThat(bytes).startsWith(prefix.encodeKey(input));
            }
        }
    }

    @Test
    void testMultipleNullableFieldsAndEncoderReuse() {
        RowType type = RowType.of(new DataType[] {INT(), STRING()}, new String[] {"a", "b"});
        List<String> keys = type.getFieldNames();
        KeyEncoder encoder = new NullableCompactedKeyEncoder(type, keys);
        NullableCompactedKeyDecoder decoder = new NullableCompactedKeyDecoder(type, keys);
        InternalRow[] rows = {row((Object) null, null), row((Object) null, "x"), row(7, null)};
        byte[][] bytes = {{0, 0}, {0, 1, 1, 0x78}, {1, 7, 0}};
        for (int i = 0; i < rows.length; i++) {
            assertThat(encoder.encodeKey(rows[i])).isEqualTo(bytes[i]);
            assertThat(decoder.decodeKey(bytes[i])).isEqualTo(rows[i]);
        }
        InternalRow longRow = row(7, repeat("x", 256));
        byte[] longKey = encoder.encodeKey(longRow);
        assertThat(encoder.encodeKey(row(7, "x"))).containsExactly(1, 7, 1, 1, 0x78);
        assertThat(encoder.encodeKey(row(7, null))).containsExactly(1, 7, 0);
        assertThat(decoder.decodeKey(longKey)).isEqualTo(longRow);
    }

    @Test
    void testRequiredFieldsKeepExistingBytesAndRejectNulls() {
        DataType[] types = {INT().copy(false), STRING().copy(false)};
        RowType type = RowType.of(types, new String[] {"a", "b"});
        KeyEncoder encoder = new NullableCompactedKeyEncoder(type, type.getFieldNames());
        KeyDecoder decoder = new NullableCompactedKeyDecoder(type, type.getFieldNames());
        assertThat(decoder.decodeKey(new byte[] {7, 0})).isEqualTo(row(7, ""));
        InternalRow[] genericRows = {row((Object) null, ""), row(7, null)};
        for (int pos = 0; pos < 2; pos++) {
            IndexedRowWriter writer = new IndexedRowWriter(types);
            writer.setNullAt(pos);
            if (pos == 1) {
                writer.writeInt(7);
            }
            IndexedRow indexed = new IndexedRow(types);
            indexed.pointTo(writer.segment(), 0, writer.position());
            for (InternalRow input : Arrays.asList(genericRows[pos], indexed)) {
                assertThatThrownBy(() -> encoder.encodeKey(input))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("Null value is not allowed");
                assertThat(encoder.encodeKey(row(7, ""))).containsExactly(7, 0);
            }
        }
    }

    @Test
    void testInvalidArgumentsAndMarkers() {
        RowType type = RowType.of(new DataType[] {INT(), STRING()}, new String[] {"a", "b"});
        List<String> keys = type.getFieldNames();
        List<BiFunction<RowType, List<String>, Object>> factories =
                Arrays.asList(NullableCompactedKeyEncoder::new, NullableCompactedKeyDecoder::new);
        for (BiFunction<RowType, List<String>, Object> factory : factories) {
            assertThatThrownBy(() -> factory.apply(type, Arrays.asList("missing")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatNullPointerException().isThrownBy(() -> factory.apply(null, keys));
            assertThatNullPointerException().isThrownBy(() -> factory.apply(type, null));
        }
        KeyDecoder decoder = new NullableCompactedKeyDecoder(type, keys);
        for (byte[] bytes : new byte[][] {{2}, {1, 7, 2}, {1, 7, (byte) 0xff}}) {
            assertThatThrownBy(() -> decoder.decodeKey(bytes))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Invalid null marker");
        }
    }
}
