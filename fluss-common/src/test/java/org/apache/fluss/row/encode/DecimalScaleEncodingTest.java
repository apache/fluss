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

import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalArray;
import org.apache.fluss.row.InternalMap;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.compacted.NullableCompactedKeyEncoder;
import org.apache.fluss.row.encode.hudi.HudiKeyEncoder;
import org.apache.fluss.row.encode.iceberg.IcebergKeyEncoder;
import org.apache.fluss.row.encode.paimon.PaimonKeyEncoder;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for decimal rescaling across row encoders and key encoders. */
class DecimalScaleEncodingTest {

    private static final String[] NORMAL_TEST_VALUES = {
        "12.5", "-12.5", "7", "0", "12.344", "12.345", "-12.345", "12.500"
    };

    private static final String[] LOSSLESS_KEY_VALUES = {"12.5", "-12.5", "7", "0", "12.500"};

    private static final String[] LOSSY_KEY_VALUES = {"12.345", "-12.345", "12.341", "0.001"};

    private static Decimal rawDecimal(String value) {
        BigDecimal bd = new BigDecimal(value);
        int scale = Math.max(bd.scale(), 0);
        int precision = Math.max(bd.precision(), Math.max(scale, 1));
        return Decimal.fromBigDecimal(bd, precision, scale);
    }

    @Test
    void testRowEncodersRescaleNormalDecimalColumns() {
        int[][] precisionScales = {{10, 2}, {25, 2}, {38, 10}};
        for (int[] ps : precisionScales) {
            int precision = ps[0];
            int scale = ps[1];
            DataType decType = DataTypes.DECIMAL(precision, scale);
            DataType[] fieldTypes =
                    new DataType[] {
                        decType,
                        DataTypes.ROW(DataTypes.FIELD("d", decType)),
                        DataTypes.ARRAY(decType),
                        DataTypes.MAP(decType, decType),
                        decType
                    };

            List<RowEncoder> encoders =
                    Arrays.asList(
                            new CompactedRowEncoder(fieldTypes),
                            new IndexedRowEncoder(fieldTypes),
                            new AlignedRowEncoder(fieldTypes));

            for (RowEncoder encoder : encoders) {
                for (String rawStr : NORMAL_TEST_VALUES) {
                    Decimal value = rawDecimal(rawStr);
                    String expected =
                            new BigDecimal(rawStr)
                                    .setScale(scale, RoundingMode.HALF_UP)
                                    .toPlainString();

                    encoder.startNewRow();
                    encoder.encodeField(0, value);
                    encoder.encodeField(1, GenericRow.of(value));
                    encoder.encodeField(2, new GenericArray(new Object[] {value, null}));
                    encoder.encodeField(3, new GenericMap(Collections.singletonMap(value, value)));
                    encoder.encodeField(4, null);
                    BinaryRow encoded = encoder.finishRow();

                    assertThat(encoded.getDecimal(0, precision, scale).toString())
                            .as("top-level %s in %s", rawStr, encoder.getClass().getSimpleName())
                            .isEqualTo(expected);
                    InternalRow nested = encoded.getRow(1, 1);
                    assertThat(nested.getDecimal(0, precision, scale).toString())
                            .isEqualTo(expected);
                    InternalArray array = encoded.getArray(2);
                    assertThat(array.getDecimal(0, precision, scale).toString())
                            .isEqualTo(expected);
                    assertThat(array.isNullAt(1)).isTrue();
                    InternalMap map = encoded.getMap(3);
                    assertThat(map.keyArray().getDecimal(0, precision, scale).toString())
                            .isEqualTo(expected);
                    assertThat(map.valueArray().getDecimal(0, precision, scale).toString())
                            .isEqualTo(expected);
                    assertThat(encoded.isNullAt(4)).isTrue();
                }

                if (precision == 10) {
                    Decimal overflow = rawDecimal("123456789012.5");
                    assertThatThrownBy(
                                    () -> {
                                        encoder.startNewRow();
                                        encoder.encodeField(0, overflow);
                                    })
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining("overflows DECIMAL(10, 2)");
                }
            }
        }
    }

    @Test
    void testKeyEncodersRescaleLosslessAndRejectLossyDecimals() {
        for (int precision : new int[] {10, 25}) {
            RowType rowType = RowType.builder().field("k", DataTypes.DECIMAL(precision, 2)).build();
            List<String> keys = Collections.singletonList("k");
            List<KeyEncoder> encoders =
                    Arrays.asList(
                            CompactedKeyEncoder.createKeyEncoder(rowType, keys),
                            new NullableCompactedKeyEncoder(rowType, keys),
                            new PaimonKeyEncoder(rowType, keys),
                            new IcebergKeyEncoder(rowType, keys),
                            new HudiKeyEncoder(rowType, keys));

            for (KeyEncoder encoder : encoders) {
                for (String rawStr : LOSSLESS_KEY_VALUES) {
                    Decimal input = rawDecimal(rawStr);
                    Decimal inColumnScale =
                            Decimal.fromBigDecimal(new BigDecimal(rawStr), precision, 2);
                    assertThat(encoder.encodeKey(GenericRow.of(input)))
                            .as(
                                    "lossless %s in %s (p=%d)",
                                    rawStr, encoder.getClass().getSimpleName(), precision)
                            .isEqualTo(encoder.encodeKey(GenericRow.of(inColumnScale)));
                }

                for (String rawStr : LOSSY_KEY_VALUES) {
                    Decimal lossy = rawDecimal(rawStr);
                    assertThatThrownBy(() -> encoder.encodeKey(GenericRow.of(lossy)))
                            .as(
                                    "lossy %s in %s (p=%d)",
                                    rawStr, encoder.getClass().getSimpleName(), precision)
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining("cannot be represented without rounding");
                }

                if (precision == 10) {
                    Decimal overflow = rawDecimal("123456789012.5");
                    assertThatThrownBy(() -> encoder.encodeKey(GenericRow.of(overflow)))
                            .as("overflow in %s", encoder.getClass().getSimpleName())
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining("overflows DECIMAL(10, 2)");
                }
            }

            // NullableCompactedKeyEncoder still handles null decimal keys cleanly.
            NullableCompactedKeyEncoder nullableEncoder =
                    new NullableCompactedKeyEncoder(rowType, keys);
            assertThat(nullableEncoder.encodeKey(GenericRow.of((Object) null)))
                    .isEqualTo(new byte[] {0x00});
        }
    }
}
