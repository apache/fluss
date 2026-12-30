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

package org.apache.fluss.row;

import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Objects;

import static org.apache.fluss.utils.DecimalUtils.add;
import static org.apache.fluss.utils.DecimalUtils.castFrom;
import static org.apache.fluss.utils.DecimalUtils.castToBoolean;
import static org.apache.fluss.utils.DecimalUtils.castToDecimal;
import static org.apache.fluss.utils.DecimalUtils.castToIntegral;
import static org.apache.fluss.utils.DecimalUtils.compare;
import static org.apache.fluss.utils.DecimalUtils.doubleValue;
import static org.apache.fluss.utils.DecimalUtils.rescale;
import static org.apache.fluss.utils.DecimalUtils.rescaleExact;
import static org.apache.fluss.utils.DecimalUtils.subtract;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link org.apache.fluss.row.Decimal} class. */
public class DecimalTest {

    @Test
    public void testNormal() {
        BigDecimal bigDecimal1 = new BigDecimal("13145678.90123");
        BigDecimal bigDecimal2 = new BigDecimal("1234567890.0987654321");
        // fromUnscaledBytes
        assertThat(Decimal.fromUnscaledBytes(bigDecimal1.unscaledValue().toByteArray(), 15, 5))
                .isEqualTo(Decimal.fromBigDecimal(bigDecimal1, 15, 5));
        assertThat(Decimal.fromUnscaledBytes(bigDecimal2.unscaledValue().toByteArray(), 23, 10))
                .isEqualTo(Decimal.fromBigDecimal(bigDecimal2, 23, 10));
        // toUnscaledBytes
        assertThat(
                        Decimal.fromUnscaledBytes(bigDecimal1.unscaledValue().toByteArray(), 15, 5)
                                .toUnscaledBytes())
                .isEqualTo(bigDecimal1.unscaledValue().toByteArray());
        assertThat(
                        Decimal.fromUnscaledBytes(bigDecimal2.unscaledValue().toByteArray(), 23, 10)
                                .toUnscaledBytes())
                .isEqualTo(bigDecimal2.unscaledValue().toByteArray());

        Decimal decimal1 = Decimal.fromUnscaledLong(10, 5, 0);
        Decimal decimal2 = Decimal.fromUnscaledLong(15, 5, 0);
        assertThat(Decimal.fromBigDecimal(new BigDecimal(10), 5, 0).hashCode())
                .isEqualTo(decimal1.hashCode());
        assertThat(decimal1.copy()).isEqualTo(decimal1);
        assertThat(Decimal.fromUnscaledLong(decimal1.toUnscaledLong(), 5, 0)).isEqualTo(decimal1);
        assertThat(Decimal.fromUnscaledBytes(decimal1.toUnscaledBytes(), 5, 0)).isEqualTo(decimal1);
        assertThat(decimal1.compareTo(decimal2)).isLessThan(0);
        assertThat(doubleValue(castFrom(10.5, 5, 1))).isEqualTo(10.5);
        assertThat(doubleValue(castFrom("123456789012345678901234567890123456789", 39, 0)))
                .isCloseTo(1.2345678901234568E38, Offset.offset(0.01));
        assertThat(add(decimal1, decimal2, 5, 0).toUnscaledLong()).isEqualTo(25);
        assertThat(
                        add(
                                        castFrom("123456789012345678901234567890123456789", 39, 0),
                                        castFrom("123456789012345678901234567890123456789", 39, 0),
                                        39,
                                        0)
                                .toBigDecimal()
                                .intValue())
                .isEqualTo(1551041066);
        assertThat(castToIntegral(decimal1)).isEqualTo(10);
        assertThat(castToBoolean(decimal1)).isTrue();

        assertThat(Decimal.fromBigDecimal(new BigDecimal(Long.MAX_VALUE), 5, 0)).isNull();
        assertThat(Objects.requireNonNull(Decimal.zero(5, 2)).toBigDecimal().intValue())
                .isEqualTo(0);
        assertThat(Objects.requireNonNull(Decimal.zero(20, 2)).toBigDecimal().intValue())
                .isEqualTo(0);

        assertThat(castToDecimal(castFrom(5.0, 10, 1), 10, 2).toString()).isEqualTo("5.00");

        assertThat(castToIntegral(castFrom(5, 5, 0))).isEqualTo(5);
        assertThat(castToIntegral(castFrom("5", 5, 0))).isEqualTo(5);

        Decimal newDecimal = castFrom(castFrom(10, 5, 2), 10, 4);
        assertThat(newDecimal.precision()).isEqualTo(10);
        assertThat(newDecimal.scale()).isEqualTo(4);
    }

    @SuppressWarnings("ConstantConditions")
    @Test
    public void testNotCompact() {
        Decimal decimal1 = Decimal.fromBigDecimal(new BigDecimal(10), 20, 0);
        Decimal decimal2 = Decimal.fromBigDecimal(new BigDecimal(15), 20, 0);
        assertThat(Decimal.fromBigDecimal(new BigDecimal(10), 20, 0).hashCode())
                .isEqualTo(decimal1.hashCode());
        assertThat(decimal1.copy()).isEqualTo(decimal1);
        assertThat(Decimal.fromBigDecimal(decimal1.toBigDecimal(), 20, 0)).isEqualTo(decimal1);
        assertThat(Decimal.fromUnscaledBytes(decimal1.toUnscaledBytes(), 20, 0))
                .isEqualTo(decimal1);
        assertThat(decimal1.compareTo(decimal2)).isLessThan(0);
        assertThat(doubleValue(castFrom(10.5, 20, 1))).isEqualTo(10.5);
        assertThat(add(decimal1, decimal2, 20, 0).toBigDecimal().longValue()).isEqualTo(25);
        assertThat(castToIntegral(decimal1)).isEqualTo(10);
        assertThat(castToBoolean(decimal1)).isTrue();

        assertThat(Decimal.fromBigDecimal(new BigDecimal(Long.MAX_VALUE), 5, 0)).isNull();
        assertThat(Decimal.zero(20, 2).toBigDecimal().intValue()).isEqualTo(0);
        assertThat(Decimal.zero(20, 2).toBigDecimal().intValue()).isEqualTo(0);

        Decimal decimal3 = Decimal.fromBigDecimal(new BigDecimal(10), 18, 0);
        Decimal decimal4 = Decimal.fromBigDecimal(new BigDecimal(15), 18, 0);
        assertThat(compare(subtract(decimal3, decimal4, 19, 0), -5)).isEqualTo(0);
        assertThat(compare(add(decimal3, decimal4, 19, 0), 25)).isEqualTo(0);
    }

    @Test
    public void testToString() {
        String val = "0.0000000000000000001";
        assertThat(castFrom(val, 39, val.length() - 2).toString()).isEqualTo(val);
        val = "123456789012345678901234567890123456789";
        assertThat(castFrom(val, 39, 0).toString()).isEqualTo(val);
    }

    @Test
    public void testRescale() {
        // Exact match returns the same instance without copying.
        Decimal exactCompact = Decimal.fromBigDecimal(new BigDecimal("12.50"), 10, 2);
        assertThat(rescale(exactCompact, 10, 2)).isSameAs(exactCompact);
        Decimal exactNonCompact = Decimal.fromBigDecimal(new BigDecimal("12.50"), 25, 2);
        assertThat(rescale(exactNonCompact, 25, 2)).isSameAs(exactNonCompact);
        assertThat(rescale(null, 10, 2)).isNull();

        // Rescaling smaller scale pads zeros; extra fractional digits round HALF_UP.
        assertThat(rescale(castFrom("12.5", 3, 1), 10, 2).toString()).isEqualTo("12.50");
        assertThat(rescale(castFrom("-12.5", 3, 1), 10, 2).toString()).isEqualTo("-12.50");
        assertThat(rescale(castFrom("12.5", 3, 1), 38, 10).toString()).isEqualTo("12.5000000000");
        assertThat(rescale(castFrom("0", 1, 0), 4, 2).toString()).isEqualTo("0.00");
        assertThat(rescale(castFrom("12.344", 5, 3), 10, 2).toString()).isEqualTo("12.34");
        assertThat(rescale(castFrom("12.345", 5, 3), 10, 2).toString()).isEqualTo("12.35");
        assertThat(rescale(castFrom("-12.345", 5, 3), 10, 2).toString()).isEqualTo("-12.35");
        assertThat(rescale(castFrom("0.004", 4, 3), 10, 2).toString()).isEqualTo("0.00");
        assertThat(rescale(castFrom("0.5", 2, 1), 1, 0).toString()).isEqualTo("1");

        // Compact <-> non-compact rescaling.
        Decimal toNonCompact = rescale(castFrom("12.345", 5, 3), 25, 2);
        assertThat(toNonCompact.precision()).isEqualTo(25);
        assertThat(toNonCompact.scale()).isEqualTo(2);
        assertThat(toNonCompact.toString()).isEqualTo("12.35");
        Decimal toCompact = rescale(castFrom("12.345", 25, 3), 10, 2);
        assertThat(toCompact.precision()).isEqualTo(10);
        assertThat(toCompact.scale()).isEqualTo(2);
        assertThat(toCompact.toString()).isEqualTo("12.35");

        // Precision overflow throws IllegalArgumentException.
        assertThatThrownBy(() -> rescale(castFrom("123456789012.5", 13, 1), 10, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("overflows DECIMAL(10, 2)");
        assertThatThrownBy(() -> rescale(castFrom("123.45", 5, 2), 4, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("overflows DECIMAL(4, 2)");
        assertThatThrownBy(() -> rescale(castFrom("99.995", 5, 3), 4, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("overflows DECIMAL(4, 2)");
    }

    @Test
    public void testRescaleExact() {
        Decimal exactCompact = Decimal.fromBigDecimal(new BigDecimal("12.50"), 10, 2);
        assertThat(rescaleExact(exactCompact, 10, 2)).isSameAs(exactCompact);
        Decimal exactNonCompact = Decimal.fromBigDecimal(new BigDecimal("12.50"), 25, 2);
        assertThat(rescaleExact(exactNonCompact, 25, 2)).isSameAs(exactNonCompact);
        assertThat(rescaleExact(null, 10, 2)).isNull();

        // Lossless rescaling succeeds (including trailing zeros).
        assertThat(rescaleExact(castFrom("12.5", 3, 1), 10, 2).toString()).isEqualTo("12.50");
        assertThat(rescaleExact(castFrom("-12.5", 3, 1), 10, 2).toString()).isEqualTo("-12.50");
        assertThat(rescaleExact(castFrom("7", 1, 0), 10, 2).toString()).isEqualTo("7.00");
        assertThat(rescaleExact(castFrom("0", 1, 0), 10, 2).toString()).isEqualTo("0.00");
        assertThat(rescaleExact(castFrom("12.500", 5, 3), 10, 2).toString()).isEqualTo("12.50");
        assertThat(rescaleExact(castFrom("12.5", 3, 1), 25, 2).toString()).isEqualTo("12.50");

        // Extra non-zero fractional digits are rejected.
        assertThatThrownBy(() -> rescaleExact(castFrom("12.345", 5, 3), 10, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot be represented without rounding")
                .hasMessageContaining("DECIMAL(10, 2)");
        assertThatThrownBy(() -> rescaleExact(castFrom("-12.345", 5, 3), 10, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot be represented without rounding");
        assertThatThrownBy(() -> rescaleExact(castFrom("0.001", 4, 3), 25, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot be represented without rounding");

        // Precision overflow is rejected.
        assertThatThrownBy(() -> rescaleExact(castFrom("123456789012.5", 13, 1), 10, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("overflows DECIMAL(10, 2)");
        assertThatThrownBy(() -> rescaleExact(castFrom("123.45", 5, 2), 4, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("overflows DECIMAL(4, 2)");
    }
}
